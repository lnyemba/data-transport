from . import common
template = common.template
class Reader (common.BasicReader,common.Internal) :
    
    def __init__(self,**_args):
        super().__init__(**_args)
        
    def get_extension(self):
        return "csv"
    
    def format_read_file(self,_file) :
        return f"read_csv('{_file}')"

    pass
class Writer (common.BasicWriter):
    def _delegate (self):
        return 'to_csv',{'index':False,'sep':','}