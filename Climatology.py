import numpy as np
import os
import xarray as xr
from pathlib import Path
from regridding_fns import update_attributes, add_crs, make_encoding
import netCDF4
import warnings
warnings.filterwarnings("ignore", category=FutureWarning)

FILL_VALUE = netCDF4.default_fillvals['f4']

class Climatology:
    def __init__(self, var, icesheet, res, gcm, method, version, out_dir):
        """Initialize the regridder with the specific configuration object."""
        self.dest_var = var
        self.icesheet = icesheet
        self.gcm = gcm
        self.method = method
        self.version = version
        self.resolution = res

        self.out_dir = f'{out_dir}{icesheet}/{gcm}/historical/{method}/{var}/v{version}/'
        self.out_dir_clim = f'{out_dir}{icesheet}/{gcm}/historical/{method}/extra/climatology/{var}/v{version}/'  
        os.makedirs(self.out_dir_clim, exist_ok=True)
        self.FILL_VALUE = netCDF4.default_fillvals['f4']

    def get_climatology_files(self):
        print('     Getting climatology files')
        years = np.arange(1960, 1990)
        files = []
        folder = self.out_dir
        for y in years:
            file = f'{self.dest_var}_{self.icesheet}_{self.gcm}_historical_{self.method}_v{self.version}_{y}.nc'
            path = os.path.join(folder, file)
            if os.path.exists(path):
                files.append(path)
            else: raise ValueError(f'{path} not found')
        print('done')
        
        return files


    def compute_climatology(self, files):
        ds = xr.open_mfdataset(files, decode_times=True, use_cftime=True, drop_variables=['time_bnds'])
        
        # Also strip the bounds pointer so xarray can't resurrect it
        if 'bounds' in ds['time'].attrs:
            del ds['time'].attrs['bounds']
        
        ds = ds.groupby(ds.time.dt.month).mean()
        ds = ds.drop_vars(['time', 'crs'], errors='ignore')
        ds = update_attributes(ds, self.dest_var, self.resolution)
        ds = add_crs(ds, self.icesheet)
        ds.attrs.update({
            'title': f'{self.dest_var} climatology 1960-1989'
        })
        return ds

    def save_climatology(self, ds):
        #ds = ds.drop_vars(['crs', 'time_bnds'])
        path = f'{self.out_dir_clim}{self.dest_var}_{self.icesheet}_{self.gcm}_historical_{self.method}_v{self.version}_1960-1989.nc'
        encoding_dict = make_encoding(ds, ['x', 'y', 'month'])
        tmp_path = path + '.part'
        ds.to_netcdf(tmp_path, encoding=encoding_dict, unlimited_dims=['month'])
        os.replace(tmp_path, path)
        print(f'     Climatology saved at {path}')


    


    