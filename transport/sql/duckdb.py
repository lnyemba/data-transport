"""
This module implements the handler for duckdb (in memory or not)
"""
from transport.sql.common import Base, BaseReader, BaseWriter
def template ():
    return {'database':'path-to-database','table':'table'}
class Duck :
    def __init__(self,**_args):
        #
        # duckdb with none as database will operate as an in-memory database
        #
        self._database = _args['database'] if 'database' in _args else ''
        #
        # In case we have host/port token
        #
        _host = _args.get('host',None)
        _token= _args.get('token',None)
        _port = _args.get('port',None)
        self._db  = str(self._database)
        self._attach = None
        if _host and _token and _port :
            self._attach = f"""ATTACH 'quack:{_host}:{_port}' AS "{self._db}" (TOKEN '{_token}'); """
            self._database = ":memory:"
        #
        # If we

    def get_provider(self):
        return "duckdb"
    
    def _get_uri(self,**_args):
        return f"""duckdb:///{self._database}"""
    def setup (self):
        if self._attach :
           self.apply(self._attach) 
    def _getConnection(self):
        if not self._attach :
            return super()._getConnection()

        else:
            _connection = super()._getConnection().connection.driver_connection
            _connection.execute(f"USE {self._db}")
            return _connection
class Reader(Duck,BaseReader) :
    def __init__(self,**_args):        
        Duck.__init__(self,**_args)
        #
        # The following line is the result of design issues (review the hierarchy)
        # @TODO: review class hierarchy and remove the line below
        _args['database'] = self._database
        BaseReader.__init__(self,**_args)
        
        self.setup()
    def _get_uri(self,**_args):
        #
        # if we are working with an in-memory database we can NOT set the attributes to be read-only
        # something to do with SQL-Alchemy
        p = self._database.strip() == ':memory:' #.startswith(":") and self._database.strip().endswith(":")
        if not p :
            return super()._get_uri(**_args),{'connect_args':{'read_only':True}}
        else:
            #
            # we have an in-memory database 
            # return super()._get_uri(**_args),{}
            return super()._get_uri(**_args)
class Writer(Duck,BaseWriter):
    def __init__(self,**_args):
        Duck.__init__(self,**_args)
        #
        # The following line is the result of design issues (review the hierarchy)
        # @TODO: review class hierarchy and remove the line below

        _args['database'] = self._database
        BaseWriter.__init__(self,**_args)
        
        self.setup()
    def write(self,_data,**_args):
        if self._database != self._db :
            _db = self._db if 'db' not in _args else _args.get('db')
            _table = _args.get('table')
            _schema= _args.get('schema','main')
            
            _handler = self._engine.connect()
            _conn = _handler.connection.driver_connection
            
            _conn.register("_data",_data)
            _conn.execute(f"USE {_db}")
            _conn.execute(f"CREATE TABLE IF NOT EXISTS {_db}.{_schema}.{_table} AS SELECT * FROM _data LIMIT 0")
            _conn.execute(f"INSERT INTO {_db}.{_schema}.{_table} SELECT * FROM _data")
            _conn.commit()

        else:
            super().write(_data,**_args)
        
