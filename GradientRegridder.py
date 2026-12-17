import xesmf as xe
import numpy as np
import xarray as xr
import pyproj
import tempfile
import os
import gzip
import shutil
import netCDF4
from glob import glob
from regridding_fns import *


class GradientRegridder:
    def __init__(self, config, var):
        """Initialize the regridder with the specific configuration object."""
        self.config = config
        self.target_grid = create_target_grid(self.config.icesheet, self.config.res)

        if self.config.src_epsg == 4326: self.periodic = True
        else: self.periodic = False
        self.regridder_obj = None

        self.grad_dest_var = f'd{var}dz'
        with open(os.path.join(ATTRS_DIR, f'{self.config.method}.json'), 'r') as f:
            j = json.load(f)
            if var not in j or 'grad_file_name' not in j[var] or 'grad_var_name' not in j[var]:
                raise KeyError(
                    f"ERROR: No gradient defined for '{var}' in attrs/{self.config.method}.json "
                    f"(needs 'grad_file_name' and 'grad_var_name'). Remove it from gradients_var_list.")
            self.dest_units = j[var]['dest_units']
            self.src_units = j[var]['src_units']
            self.grad_src_var = j[var]['grad_var_name']
            check_units(self.src_units, self.dest_units, var)
            grad_file = j[var]['grad_file_name']
            self.grad_files = sorted(f for f in glob(f'{self.config.grad_dir}{grad_file}*')
                                     if f.endswith(('.nc', '.nc4')))
            if not self.grad_files:
                raise FileNotFoundError(
                    f'ERROR: No gradient files (.nc/.nc4) found for {grad_file}* in {self.config.grad_dir}')

        self.out_dir = f'{self.config.out_dir}{self.config.icesheet}/{self.config.gcm}/{self.config.scenario}/{self.config.method}/{self.grad_dest_var}/v{self.config.version}/'        
        os.makedirs(self.out_dir, exist_ok=True)
        self.grid = self.config.src_mask

        self.FILL_VALUE = netCDF4.default_fillvals['f4']

    def regrid_gradients(self):
        for f in self.grad_files:
            syear, eyear = find_yearrange_from_filename(f)

            print(f'     Regridding gradient file for {self.grad_dest_var} in 1-year chunks...')
            
            ds_full = xr.open_dataset(f, decode_times=False)
            src_calendar = get_source_calendar(ds_full)
            if self.config.icesheet=='GrIS':
                g = xr.open_dataset(self.grid)
                ds_full['x'] = g.x.values
                ds_full['y'] = g.y.values
            total_years = eyear - syear + 1
            if ds_full.sizes.get('time', 0) != total_years:
                raise ValueError(
                    f"ERROR: {os.path.basename(f)} has {ds_full.sizes.get('time', 0)} time steps but its "
                    f"name says {syear}-{eyear} ({total_years} years); expected one value per year")

            for year in range(syear, eyear+1, 1):
                print(f"       Processing Year: {year}")
                file_name = f'{self.grad_dest_var}_{self.config.icesheet}_{self.config.gcm}_{self.config.scenario}_{self.config.method}_v{self.config.version}_{year}.nc'
                final_output_path = os.path.join(self.out_dir, file_name)

                if is_complete_output(final_output_path):
                    print(f'       Skipping {year}: output already exists')
                    continue

                start_idx = (year - syear)
                end_idx = start_idx + 1
                
                ds_chunk = ds_full.isel(time=slice(start_idx, end_idx))
                ds_chunk = ds_chunk[[self.grad_src_var]]
                
                ds_out = ds_chunk.interp_like(self.target_grid, method="linear")
                ds_out = fill_nearest_output(ds_out, self.grad_src_var, self.config.masks_path)
                ds_out = add_time_annual(ds_out, year, year) # Start/End are the same
                ds_out = configure_variables(ds_out, self.grad_src_var, self.grad_dest_var) 
                
                if self.src_units == 'mmwe' and self.dest_units == 'kg m-2 s-1':
                    ds_out = convert_mmwe_flux(ds_out, monthly=False, calendar=src_calendar)
                    
                ds_out = ds_out.fillna(self.FILL_VALUE) 
                ds_out = update_attributes(ds_out, self.grad_dest_var, self.config.res, self.config.global_attrs)
                save_netdf(ds_out, final_output_path, self.config.icesheet, gradients = True)
            