import numpy as np
import os
import xarray as xr
import netCDF4
from glob import glob

from regridding_fns import *

class Anomalies:
    def __init__(self, var, icesheet, gcm, method, scenario, version, out_dir):
        """Initialize the regridder with the specific configuration object."""
        self.dest_var = var
        self.anom_var = f'{var}-anomaly'
        self.icesheet = icesheet
        self.gcm = gcm
        self.method = method
        self.version = version
        self.scenario = scenario

        self.out_dir = f'{out_dir}' 
        self.out_dir_anom = f'{out_dir}{icesheet}/{gcm}/{scenario}/{method}/{var}-anomaly/v{version}/'    
        os.makedirs(self.out_dir_anom, exist_ok=True)
        self.FILL_VALUE = netCDF4.default_fillvals['f4']

    def get_climatology(self):
        print('     Getting climatology')
        folder = f'{self.out_dir}{self.icesheet}/{self.gcm}/historical/{self.method}/extra/climatology/{self.dest_var}/v{self.version}/' 
        file = f'{self.dest_var}_{self.icesheet}_{self.gcm}_historical_{self.method}_v{self.version}_1960-1989.nc'
        path = os.path.join(folder, file)
        if os.path.exists(path):
            clim = xr.open_dataset(path)
            return clim
        else: 
            print('Make sure you run the historical period first (to compute climatology)')
            raise ValueError(f'{path} not found')

    def compute_anomalies_file(self, clim, file):

        y = int(file.replace('.nc', '').split('_')[-1])
        ds = xr.open_dataset(file)
        time_bnds_data = month_bounds(ds.time.values)
        anomaly = (ds[self.dest_var] - clim[self.dest_var].values).to_dataset(name=self.anom_var)
        anomaly.attrs = dict(ds.attrs)
        anomaly.attrs.update({'title':f'{self.dest_var} anomaly relative to 1960-1989 climatology'})
        anomaly = update_attributes(anomaly, self.anom_var)
        anomaly = add_crs(anomaly, self.icesheet)

        fname = f'{self.anom_var}_{self.icesheet}_{self.gcm}_{self.scenario}_{self.method}_v{self.version}_{y}.nc'
        encoding_dict = make_encoding(anomaly, ['x', 'y', 'time'])
        encoding_dict['time'] = {
            'dtype': 'float64',
            'units': 'days since 1850-01-01 00:00:00',
            'calendar': 'standard',
            '_FillValue': None,
        }
        anomaly.to_netcdf(f'{self.out_dir_anom}{fname}',encoding=encoding_dict,unlimited_dims=['time'])

            # Append time_bnds using netCDF4 directly
        time_units = 'days since 1850-01-01 00:00:00'
        with netCDF4.Dataset(f'{self.out_dir_anom}{fname}', 'a') as nc:
            if 'nv' not in nc.dimensions:
                nc.createDimension('nv', 2)
            tb = nc.createVariable('time_bnds', 'f8', ('time', 'nv'))
            tb[:] = time_bnds_data
            tb.units = time_units
            tb.calendar = 'standard'
            tb.long_name = 'time bounds'

       



    