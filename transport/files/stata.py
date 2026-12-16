from . import common
template = common.template
class Reader (common.BasicReader,common.External) :
    
    def __init__(self,**_args):
        super().__init__(**_args)
        
    def get_extension(self):
        return "dta"
    def format_read_file(self,_filename) :
        return f"read_dta ('{_filename}')"


    pass
class Writer (common.BasicWriter):
    def _delegate(self):
        return 'to_stata',{'write_index':False,'version':118}
    pass