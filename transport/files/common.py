# from ..factory import get
from ..sql import duckdb

from glob import glob
import os
import pandas as pd


def template () :
    return {"data":[
        {"schema":"schema-name","table":"table-name","files":"path-to-files-for the given table"},
        {"table":"table-name","files":"list-of-files-mapped-to-table"},
        {"files":"files-to-load-each-each-table-is-file"},
        {"schema":"schema-name","files":"files-to-load-each-each-table-is-file-in-designated-schema"}
    
    ]}

class Database :
    """
    The way in which the setup works will consist in two scenarios :
        1. Files are loaded individiually, the table names will be the filename
        2. tables are specified, the files will be aggregated into a single table
    If no schema is specified the default (main) will be used.
    """
    def __init__(self,**_args):
        self._extension = None
        self._dbr = None
        
    def _install(self):
        self._dbr.apply(f"INSTALL {self._extension}") ;

    def _isSetup (self, _table,_schema) :
        _df = self._dbr.apply(f"SELECT table_name,table_schema FROM INFORMATION_SCHEMA.COLUMNS WHERE table_name = '{_table}' and table_schema = '{_schema}'")
        return _df.shape[0] > 0

    def _setup (self):
        _sql = []
        _schemas = []
        for _info in self._dataInfo :
            _table = _info.get('table',None)
            _table = f'"{_table}"' if _table and '-' in _table else _table
            _schema= _info.get('schema','main')
            _files = _info.get('files')
            _schemas.append(f'CREATE SCHEMA IF NOT EXISTS {_schema} ;')            
            if _table :
                _files = self.format_read_file(_files)
                
                _sql.append(f"CREATE OR REPLACE VIEW {_schema}.{_table} AS SELECT * FROM {_files}")
            else:
                _names = glob(_files)
                for _name in _names :

                    _table = _name.split(os.sep)[-1].split('.')[0].strip()
                    _table = f'"{_table}"' if '-' in _table else _table
                    _name = self.format_read_file(_name)
                    _sql.append(f"CREATE OR REPLACE VIEW {_schema}.{_table} AS SELECT * FROM {_name}")
                #
                # -- At this point we can/should
        #
        # At this point we create the structure we are interested in
        _schemas = list(set(_schemas))
        self._dbr.apply('\n'.join(_schemas))

        # Once the schemas are created we can create all the tables
        self._dbr.apply(';'.join(_sql))
       
    def get_extension(self):
        raise Exception ("Invalid operation, extension is not specified")
class Internal:
    """
    This class is intended for built-in extensions csv ...
    """
    def _has (self):
        return True 
    def _load (self):
        pass

class External :
    def _has (self):
        """
        Checks to see if the extension exists or not
        """
        _df = self._dbr.apply("SELECT * FROM duckdb_extensions()")
        _indexes = _df.apply(lambda row: (self._extension in row.extension_name) or (self._extension in row.aliases) and row.installed == True, axis=1)
        p = _df[_indexes].shape[0] > 0 #-- extension is recognized
        q = _df[_indexes].installed.values[0] if p else False 
        return (p and q)
    def _load (self):
        """
        This function load the extension (if need be)
        """
        self._dbr.apply(f"LOAD {self._extension} ;")


class BasicReader (Database):
    """
    In case the user does not want the database specified it can be run in-memory
    This class is essentially a wrapper around transport.sql.duckdb.Reader
    """
    def __init__(self,**_args):
        super().__init__(**_args)
        # _files,_schemas = self.files(_args.get('files'))
        
        self._extension = self.get_extension()
        self._database = _args.get('database',':memory:')
        self._dataInfo = _args.get('data')
        _args['database'] = ':memory:'
        self._dbr = duckdb.Reader (**_args)
        if not self._has() :
            self._install()
        self._load()
        self._setup()
        #
        # -- apply the script (here)
    def format_read_file(self,_filename):
        return f"'{_filename}'"
    def meta(self,**_args):
        return self._dbr.meta(**_args)
    def read(self,**_args):
        return self._dbr.read(**_args)

class BasicWriter():
    def __init__(self,**_args):
        self._filename = _args.get('file')

    def _delegate (self):
        pass
    def write(self,_data,**_args):
        if type(_data) != pd.DataFrame :
            _data = pd.DataFrame(_data)
        _name,_kwargs = self._delegate()
        _filename = _args.get('file',self._filename)
        _pointer = getattr(_data,_name)
        _pointer(_filename,**_kwargs)
