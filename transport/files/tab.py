from . import csv
from . import common

template = common.template
class Reader (csv.Reader):
    def __init__(self,**_args):
        super().__init__(**_args)
    def format_read_file(self,_file) :
        return f"read_csv('{_file}',delim='\t')"

class Writer(csv.Writer):
    def __init__(self,**_args):
        super().__init__(**_args)
    def _delegate (self):
        return 'to_csv',{'index':False,'sep':'\t'}        