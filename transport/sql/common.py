"""
This file encapsulates common operations associated with SQL databases via SQLAlchemy

"""
import sqlalchemy as sqa
from sqlalchemy import text , MetaData, inspect

import pandas as pd
def template():
    return {'host':'localhost','database':'database','table':'table'}
class Base:
    def __init__(self,**_args):
        self._host = _args['host'] if 'host' in _args else 'localhost'
        self._port = None
        self._database = _args['database']
        self._table = _args['table'] if 'table' in _args else None
        self._schema = _args.get('schema',None)
        _uri = self._get_uri(**_args)
        if type(_uri) == str :
            self._engine= sqa.create_engine(_uri,future=True)
        else:
            
            _uri,_kwargs = _uri
            self._engine= sqa.create_engine(_uri,**_kwargs,future=True)
    def _set_uri(self,**_args) :
        """
        :provider   provider
        :host       host and port
        :account    account user/pwd
        """
        _account = _args['account'] if 'account' in _args else  None
        _host   = _args['host']
        _provider = _args['provider'].replace(':','').replace('/','').strip()
    def _get_uri(self,**_args):
        """
        This function will return the formatted uri for the sqlAlchemy engine
        """
        raise Exception ("Function Needs to be implemented ")
    def _meta (self,**_args):
        """
        This function returns the schema (table definition) of a given table
        :table  optional name of the table (can be fully qualified)
        """
        _table = self._table if 'table' not in _args else _args['table']
        _map = {'TINYINT':'INTEGER','BIGINT':'INTEGER','TEXT':'STRING','DOUBLE_PRECISION':'FLOAT','NUMERIC':'FLOAT','DECIMAL':'FLOAT','REAL':'FLOAT'}
        _schema = []
        # if _table :
        #     if sqa.__version__.startswith('1.') :
        #         _handler = sqa.MetaData(bind=self._engine)
        #         _handler.reflect()
        #     else:
        #         #
        #         # sqlalchemy's version 2.+
        #         _handler = sqa.MetaData()
        #         _handler.reflect(bind=self._engine)
        #     #
        #     # Let us extract the schema with the native types
        #     _map = {'BIGINT':'INTEGER','TEXT':'STRING','DOUBLE_PRECISION':'FLOAT','NUMERIC':'FLOAT','DECIMAL':'FLOAT','REAL':'FLOAT'}
        #     _schema = [{"name":_attr.name,"type":_map.get(str(_attr.type),str(_attr.type))} for _attr in _handler.tables[_table].columns]
        #
        try:
            if _table :
                _inspector = inspect(self._engine)
                _columns = _inspector.get_columns(_table)
                _schema = [{'name':column['name'],'type':_map.get(str(column['type']),str(column['type'])) } for column in _columns]
                return _schema
        except Exception as e:
            pass

        # else:
        return []
    def meta(self, **_args):
        sql = "SELECT table_name, table_schema,column_name, data_type  from INFORMATION_SCHEMA.COLUMNS"
        if _args.get('table',None) :
            table = _args.get('table')
            sql = f"{sql} WHERE table_name = '{table}'"
            if _args.get('schema',self._schema) :
                _schema = _args.get('schema',self._schema)
                sql = f"{sql} AND table_schema = '{_schema}'"
                
        if self._engine.name in ['sqlite','sqlite3'] :
            _names = self.apply("SELECT tbl_name as table_name FROM sqlite_master").table_name.values.tolist()
            _catalog = pd.DataFrame ()
            for _name in _names :
                _info = self.apply(f'SELECT * FROM {_name} LIMIT 20')
                _schema =  pd.DataFrame({"column_name":_info.dtypes.index.tolist()[1:],"data_type": [x.name for x in _info.dtypes.tolist()[1:]]})
                _schema['table_name'] = _name
                _schema = _schema[['table_name','column_name','data_type']]
                
                if _catalog.shape[0] :
                    _catalog = _schema.copy()
                else:
                    _catalog = pd.concat([_catalog,_schema],ignore_index=True)
            return _catalog
        elif self._engine.name in ['mariadb'] :
            sql = "SHOW TABLES"
        return self.apply(sql)
    @staticmethod
    def _default_schema(insp, dialect):
        """
        Pick the schema when the caller gave none.
          - sqlite:     no schemas, so None ('main' is implicit)
          - mysql:      schema == database, so None (the connection's database is used)
          - postgresql: 'public' unless the dialect reports otherwise
          - duckdb:     'main' unless the dialect reports otherwise
        """
        if dialect in ('sqlite', 'mysql', 'mariadb'):
            return None
        try:
            return insp.default_schema_name
        except AttributeError:
            return {'postgresql': 'public', 'duckdb': 'main'}.get(dialect)        
    def  has(self,**_args):
        return self.meta(**_args)
    def apply(self,sql):
        """
        Executing sql statement that returns query results (hence the restriction on sql and/or with)
        :sql    SQL query to be exectued

        @TODO: Execution of stored procedures
        """
        if sql.strip().lower().startswith('select') or sql.strip().lower().startswith('with') or sql.strip().startswith('show'):
            
            return pd.read_sql(sql,self._engine) 
        else:
            _handler = self._engine.connect()
            _handler.execute(text(sql))
            _handler.commit ()
            _handler.close()
        return None

class SQLBase(Base):
    def __init__(self,**_args):
        super().__init__(**_args)
        self._schema = _args.get('schema',None)
    def get_provider(self):
        raise Exception ("Provider Needs to be set ...")
    def get_default_port(self) :
        raise Exception ("default port needs to be set")
    
    def _get_uri(self,**_args):
        _host = self._host 
        _account = ''
        if self._port :
            _port = self._port
        else:
            _port = self.get_default_port()

        _host = f'{_host}:{_port}'
        
        if 'username' in _args :
            _account = ''.join([_args['username'],':',_args['password'],'@'])
        _database = self._database
        _provider = self.get_provider().replace(':','').replace('/','')
        # _uri = [f'{_provider}:/',_account,_host,_database]
        # _uri = [_item.strip() for _item in _uri if _item.strip()]
        # return '/'.join(_uri)
        return f'{_provider}://{_host}/{_database}' if _account == '' else f'{_provider}://{_account}{_host}/{_database}'
    def close(self,) :
        try:
            self._engine.dispose()
        except :
            pass
class BaseReader(SQLBase):
    def __init__(self,**_args):
        super().__init__(**_args)    
    def read(self,**_args):
        """
        This function will read a query or table from the specific database
        """
        if 'sql' in _args :
            sql = _args['sql']
        else:
            _table = _args['table'] if 'table' in _args else self._table
            if self._schema and type(self._schema) == str :
                _table = f'{self._schema}.{_table}'
            sql = f'SELECT * FROM {_table}'
        return self.apply(sql)
    

class BaseWriter (SQLBase):
    """
    This class implements SQLAlchemy support for Writting to a data-store (RDBMS)
    """
    def __init__(self,**_args):
        super().__init__(**_args)
        
    def write(self,_data,**_args):
        
        if type(_data) == dict :
            _df = pd.DataFrame([_data])
        elif type(_data) == list :
            _df = pd.DataFrame(_data)
        else:
            _df = _data.copy()
        #
        # We are assuming we have a data-frame at this point
        #
        _table = _args['table'] if 'table' in _args else self._table
        _mode = {'chunksize':2000000,'if_exists':'append','index':False}
        for key in ['if_exists','index','chunksize'] :
            if key in _args :
                _mode[key] = _args[key]
        # if 'schema' in _args :
        #     _mode['schema'] = _args['schema']
        # if 'if_exists' in _args :
        #     _mode['if_exists'] = _args['if_exists']
        if 'schema' in _args and type(_args['schema']) == str:
            self._schema = _args.get('schema',None)
        if self._schema :
           _mode['schema'] = self._schema
        _df.to_sql(_table,self._engine,**_mode)