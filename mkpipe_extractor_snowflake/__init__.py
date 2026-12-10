from typing import Optional

from mkpipe.spark.base import BaseExtractor
from mkpipe.models import ConnectionConfig, ExtractResult, TableConfig
from mkpipe.utils import get_logger

JAR_PACKAGES = [
    'net.snowflake:spark-snowflake_2.13:3.2.2-spark_4.1',
    'net.snowflake:snowflake-jdbc:3.24.0',
]

logger = get_logger(__name__)


class SnowflakeExtractor(BaseExtractor, variant='snowflake'):
    def __init__(self, connection: ConnectionConfig):
        self.connection = connection
        self.host = connection.host
        self.port = connection.port or 443
        self.username = connection.user
        self.password = str(connection.password or '')
        self.database = connection.database
        self.schema = connection.schema or 'PUBLIC'
        self.warehouse = connection.warehouse
        self.private_key_file = connection.private_key_file
        self.private_key_file_pwd = connection.private_key_file_pwd

    @staticmethod
    def _read_pem_key(key_path: str, passphrase: Optional[str] = None) -> str:
        from cryptography.hazmat.primitives import serialization
        from cryptography.hazmat.backends import default_backend

        with open(key_path, 'rb') as f:
            key_data = f.read()

        pwd_bytes = passphrase.encode() if passphrase else None
        private_key = serialization.load_pem_private_key(
            key_data, password=pwd_bytes, backend=default_backend()
        )
        key_bytes = private_key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
        # Strip PEM header/footer and newlines to get raw base64 content
        key_str = (
            key_bytes.decode('utf-8')
            .replace('-----BEGIN PRIVATE KEY-----', '')
            .replace('-----END PRIVATE KEY-----', '')
            .strip()
        )
        return key_str

    def _base_options(self) -> dict:
        import os

        opts = {
            'sfURL': f'{self.host}:{self.port}',
            'sfUser': self.username,
            'sfDatabase': self.database,
            'sfSchema': self.schema,
            'sfWarehouse': self.warehouse,
        }
        if self.private_key_file:
            key_path = os.path.expanduser(self.private_key_file)
            opts['pem_private_key'] = self._read_pem_key(
                key_path, self.private_key_file_pwd
            )
        else:
            opts['sfPassword'] = self.password
        return opts

    def _build_reader(self, spark, dbtable: str, extra_opts: Optional[dict] = None):
        opts = {**self._base_options(), 'dbtable': dbtable}
        if extra_opts:
            opts.update(extra_opts)
        reader = spark.read.format('net.snowflake.spark.snowflake')
        for k, v in opts.items():
            reader = reader.option(k, v)
        return reader.load()

    def _resolve_custom_query(self, table: TableConfig) -> Optional[str]:
        import os

        if table.custom_query:
            return table.custom_query
        if table.custom_query_file:
            path = os.path.abspath(
                os.path.join(os.getcwd(), 'sql', table.custom_query_file)
            )
            with open(path) as f:
                return f.read()
        return None

    def detect_tz_aware(self, table, spark):
        """Snowflake TIMESTAMP_LTZ is an instant; NTZ users set iterate_column_tz='naive'."""
        return table.iterate_column_type == 'datetime'


    def watermark_literal(self, value, table, spark=None):
        if value.endswith('+00'):
            return f"TO_TIMESTAMP_TZ('{value}')"
        return f"'{value}'"
    def extract(
        self, table: TableConfig, spark, last_point: Optional[str] = None
    ) -> ExtractResult:
        logger.info(
            {
                'table': table.target_name,
                'status': 'extracting',
                'replication_method': table.replication_method.value,
            }
        )

        custom_query = self._resolve_custom_query(table)

        has_static_bounds = table.filter_lower_bound is not None or table.filter_upper_bound is not None
        columns = table.iterate_columns
        is_multi = table.is_multi_iterate_column

        if table.replication_method.value == 'incremental' and table.iterate_column:

            if has_static_bounds:
                col_conditions = []
                for col in columns:
                    parts = []
                    if table.filter_lower_bound is not None:
                        if table.iterate_column_type == 'int':
                            parts.append(f'{col} >= {table.filter_lower_bound}')
                        else:
                            parts.append(f"{col} >= '{table.filter_lower_bound}'")
                    if table.filter_upper_bound is not None:
                        if table.iterate_column_type == 'int':
                            parts.append(f'{col} < {table.filter_upper_bound}')
                        else:
                            parts.append(f"{col} < '{table.filter_upper_bound}'")
                    col_conditions.append('(' + ' AND '.join(parts) + ')')
                if is_multi:
                    filter_clause = 'WHERE ' + ' OR '.join(col_conditions)
                else:
                    filter_clause = 'WHERE ' + ' AND '.join(parts)
                write_mode = 'append'
            elif last_point:
                write_mode = 'append'
                last_point = self.normalize_watermark(last_point, table, spark)
                lp_literal = self.watermark_literal(last_point, table, spark)
                if is_multi:
                    or_parts = []
                    for col in columns:
                        if table.iterate_column_type == 'int':
                            or_parts.append(f'{col} >= {last_point}')
                        else:
                            or_parts.append(f'{col} >= {lp_literal}')
                    filter_clause = 'WHERE ' + ' OR '.join(or_parts)
                else:
                    if table.iterate_column_type == 'int':
                        filter_clause = f'WHERE {columns[0]} >= {last_point}'
                    else:
                        filter_clause = f'WHERE {columns[0]} >= {lp_literal}'
            else:
                write_mode = 'overwrite'
                filter_clause = 'WHERE 1=1'

            if custom_query:
                sql = custom_query.replace('{query_filter}', filter_clause)
            else:
                sql = f'SELECT * FROM {table.name} {filter_clause}'

            dbtable = f'({sql}) q'
            last_point_value = None

            # Resolve watermark + empty check with a single source-side
            # MAX query (same filter as the data read) instead of Spark-side
            # take/agg over the full delta.
            tz_aware = (
                self.resolve_tz_aware(table, spark)
                if table.iterate_column_type == 'datetime'
                else False
            )
            if table.iterate_column_type == 'int':
                max_cols = ', '.join(
                    f'MAX({c}) AS _mk_m{i}' for i, c in enumerate(columns)
                )
            elif tz_aware:
                # Epoch microseconds are timezone-free, so neither the
                # Python process timezone nor the Snowflake session timezone
                # can shift the stored watermark.
                max_cols = ', '.join(
                    f'MAX(DATE_PART(EPOCH_MICROSECOND, {c})) AS _mk_m{i}'
                    for i, c in enumerate(columns)
                )
            else:
                max_cols = ', '.join(
                    f'MAX({c}) AS _mk_m{i}' for i, c in enumerate(columns)
                )
            wm_dbtable = f'(SELECT {max_cols} FROM {dbtable}) _mk_wm'
            row = self._build_reader(spark, wm_dbtable).first()
            values = [row[f'_MK_M{i}'] for i in range(len(columns))] if row is not None else []
            values = [v for v in values if v is not None]
            if not values:
                if write_mode == 'overwrite':
                    logger.info({'table': table.target_name, 'status': 'empty_source_initial_load'})
                else:
                    logger.info({'table': table.target_name, 'status': 'no_new_data'})
                    return ExtractResult(df=None, write_mode=write_mode)
            else:
                last_point_value = self.format_watermark(max(values), table, spark)

            df = self._build_reader(spark, dbtable)
        else:
            write_mode = 'overwrite'
            if custom_query:
                sql = custom_query.replace('{query_filter}', 'WHERE 1=1')
                dbtable = f'({sql}) q'
            else:
                dbtable = table.name
            df = self._build_reader(spark, dbtable)
            last_point_value = None

        logger.info(
            {
                'table': table.target_name,
                'status': 'extracted',
                'write_mode': write_mode,
            }
        )
        return ExtractResult(
            df=df, write_mode=write_mode, last_point_value=last_point_value
        )
