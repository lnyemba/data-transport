
from . import common
import os
template = common.template
class Reader (common.BasicReader,common.Internal) :
    """"
    This function will read parquet files from a specified location
    """
    
    def __init__(self,**_args):
        super().__init__(**_args)
        
    def get_extension(self):
        return "parquet"
    

    pass
class Writer (common.BasicWriter):
    def _delegate(self):
        return 'to_parquet',{'index':False}