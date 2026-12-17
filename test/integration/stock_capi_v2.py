"""Minimal test-only ctypes binding to the v2 C API (duckdb_v2.h) of the unmodified DuckDB library.

DuckDB 2.0 declares every v2 function unstable: check these signatures when updating DuckDB."""
import ctypes as C
from paths import DUCKDB_LIBRARY

P, OUT, SIZE = C.c_void_p, C.POINTER(C.c_void_p), C.c_uint64
GLOBAL = 1  # DUCKDB_V2_SETTING_SCOPE_GLOBAL


class Text(C.Structure):
    """duckdb_v2_str and duckdb_v2_identifier_t: a borrowed view, not null-terminated."""
    _fields_ = [('ptr', P), ('len', SIZE)]

    @classmethod
    def of(cls, value):
        data = str(value).encode()
        buffer = C.create_string_buffer(data)
        view = cls(C.cast(buffer, P), len(data))
        view.buffer = buffer  # the bytes live as long as the view
        return view

    def __str__(self):
        return C.string_at(self.ptr, self.len).decode() if self.ptr else ''


TEXT = C.POINTER(Text)
# duckdb_v2_<name>(arguments..., duckdb_v2_error_info_handle *err), called through Host.call.
FUNCTIONS = {
    'library_version': [TEXT],
    'environment_create': [OUT],
    'instance_create_with_options': [P, TEXT, TEXT, SIZE, OUT],
    'instance_get_config': [P, OUT],
    'instance_attach': [P, TEXT, TEXT, P, C.c_bool],
    'instance_detach': [P, TEXT],
    'instance_set_default': [P, TEXT],
    'config_set_option_text': [P, TEXT, TEXT, C.c_int],
    'attach_options_create': [P, OUT],
    'attach_options_set': [P, TEXT, TEXT],
    'connection_create': [P, OUT],
    'parse_sql': [P, C.c_char_p, C.c_bool, OUT],
    'statement_iterator_next': [P, OUT],
    'statement_bind': [P, P, OUT, OUT],
    'statement_execute': [P, P, TEXT, OUT, SIZE, OUT],
    'result_fetch_chunk': [P, OUT],
    'data_chunk_get_size': [P, C.POINTER(SIZE)],
    'data_chunk_get_vector_count': [P, C.POINTER(SIZE)],
    'data_chunk_get_vector': [P, SIZE, OUT],
    'vector_get_value': [P, SIZE, OUT],
    'value_is_null': [P, C.POINTER(C.c_bool)],
    'value_to_string': [P, C.c_char_p, SIZE, C.POINTER(SIZE)],
}
# duckdb_v2_<name>_destroy(handle *): no error handle.
HANDLES = ['environment', 'instance', 'attach_options', 'connection', 'statement_iterator', 'sql_statement', 'schema',
           'result', 'data_chunk', 'value', 'error_info']


class Error(RuntimeError):
    def __init__(self, code, text):
        super().__init__(text)
        self.code = code


class Host:
    """One environment with one instance, which starts without any attached database."""

    def __init__(self, **options):
        self.lib = C.CDLL(DUCKDB_LIBRARY, mode=C.RTLD_GLOBAL)
        for name, arguments in FUNCTIONS.items():
            self.declare(name, [*arguments, OUT])
        for name in HANDLES:
            self.declare(name + '_destroy', [OUT])
        self.declare('error_info_get_text', [P, TEXT])
        options = {'allow_unsigned_extensions': 'true', **options}
        keys, values = [Text.of(name) for name in options], [Text.of(value) for value in options.values()]
        names, settings = (Text * len(keys))(*keys), (Text * len(values))(*values)
        self.env, self.instance, self.connections = P(), P(), []
        self.call('environment_create', C.byref(self.env))
        try:
            self.call('instance_create_with_options', self.env, names, settings, len(keys), C.byref(self.instance))
        except BaseException:
            self.close()
            raise

    def declare(self, name, arguments):
        function = getattr(self.lib, 'duckdb_v2_' + name)
        function.argtypes, function.restype = arguments, C.c_int

    def call(self, name, *arguments):
        error = P()
        code = getattr(self.lib, 'duckdb_v2_' + name)(*arguments, C.byref(error))
        try:
            if code:
                text = Text()
                if error:
                    self.lib.duckdb_v2_error_info_get_text(error, C.byref(text))
                raise Error(code, str(text) or f'{name} failed with code {code}')
        finally:
            self.destroy('error_info', error)

    def destroy(self, kind, handle):
        code = getattr(self.lib, f'duckdb_v2_{kind}_destroy')(C.byref(handle))
        assert code == 0, f'{kind}_destroy returned {code}'

    def version(self):
        text = Text()
        self.call('library_version', C.byref(text))
        return str(text)

    def set_global(self, name, value):
        """Write a setting through the instance's config: no SQL SET, hence no planner."""
        config = P()  # borrowed from the instance
        self.call('instance_get_config', self.instance, C.byref(config))
        self.call('config_set_option_text', config, Text.of(name), Text.of(value), GLOBAL)

    def attach(self, path, name=None, options=None, default=False):
        """duckdb_v2_instance_attach: every option value is passed as text."""
        handle = P()
        try:
            if options:
                self.call('attach_options_create', self.instance, C.byref(handle))
                for key, value in options.items():
                    self.call('attach_options_set', handle, Text.of(key), Text.of(value))
            self.call('instance_attach', self.instance, Text.of(name) if name else None, Text.of(path), handle, default)
        finally:
            self.destroy('attach_options', handle)

    def detach(self, name):
        self.call('instance_detach', self.instance, Text.of(name))

    def set_default(self, name):
        self.call('instance_set_default', self.instance, Text.of(name))

    def connect(self):
        conn = P()
        self.call('connection_create', self.instance, C.byref(conn))
        self.connections.append(conn)
        return conn

    def statements(self, conn, sql):
        iterator = P()
        self.call('parse_sql', conn, sql.encode(), True, C.byref(iterator))
        try:
            while True:
                statement = P()
                self.call('statement_iterator_next', iterator, C.byref(statement))
                if not statement:
                    return
                try:
                    yield statement
                finally:
                    self.destroy('sql_statement', statement)
        finally:
            self.destroy('statement_iterator', iterator)

    def bind(self, conn, sql):
        """Bind every statement without executing it."""
        for statement in self.statements(conn, sql):
            schema = P()
            self.call('statement_bind', conn, statement, C.byref(schema), None)
            self.destroy('schema', schema)

    def query(self, conn, sql):
        """Run every statement to completion; the rows of the last one, as tuples of text or None."""
        rows = []
        for statement in self.statements(conn, sql):
            result = P()
            self.call('statement_execute', conn, statement, None, None, 0, C.byref(result))
            try:
                rows = list(self.rows(result))
            finally:
                self.destroy('result', result)
        return rows

    def rows(self, result):
        while True:
            chunk, size, columns = P(), SIZE(), SIZE()
            self.call('result_fetch_chunk', result, C.byref(chunk))
            if not chunk:
                return
            try:
                self.call('data_chunk_get_size', chunk, C.byref(size))
                self.call('data_chunk_get_vector_count', chunk, C.byref(columns))
                vectors = [P() for _ in range(columns.value)]  # borrowed from the chunk
                for index, vector in enumerate(vectors):
                    self.call('data_chunk_get_vector', chunk, index, C.byref(vector))
                for row in range(size.value):
                    yield tuple(self.cell(vector, row) for vector in vectors)
            finally:
                self.destroy('data_chunk', chunk)

    def cell(self, vector, row):
        value, null, length = P(), C.c_bool(), SIZE()
        self.call('vector_get_value', vector, row, C.byref(value))
        try:
            self.call('value_is_null', value, C.byref(null))
            if null.value:
                return None
            self.call('value_to_string', value, None, 0, C.byref(length))
            text = C.create_string_buffer(length.value + 1)
            self.call('value_to_string', value, text, len(text), C.byref(length))
            return text.raw[:length.value].decode()
        finally:
            self.destroy('value', value)

    def close(self):
        """Connections first; the environment refuses (asserted) while its instance is alive."""
        for conn in self.connections:
            self.destroy('connection', conn)
        self.connections = []
        self.destroy('instance', self.instance)
        self.destroy('environment', self.env)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
