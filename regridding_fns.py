import xarray as xr
import pyproj
import numpy as np
import pandas as pd
import re
import cftime
from scipy import ndimage
import xesmf as xe
import json
import netCDF4
import os
from glob import glob
from datetime import timedelta
from config_reader import ATTRS_DIR

FILL_VALUE = netCDF4.default_fillvals['f4']

# CF grid-mapping attributes for the ISMIP7 output grids (WGS84 polar stereographic)
CRS_ATTRS = {
    'GrIS': {  # EPSG:3413, NSIDC Sea Ice Polar Stereographic North
        'grid_mapping_name': 'polar_stereographic',
        'straight_vertical_longitude_from_pole': -45.0,
        'latitude_of_projection_origin': 90.0,
        'standard_parallel': 70.0,
        'false_easting': 0.0,
        'false_northing': 0.0,
        'semi_major_axis': 6378137.0,
        'inverse_flattening': 298.257223563,
        'epsg_code': 'EPSG:3413',
    },
    'AIS': {  # EPSG:3031, Antarctic Polar Stereographic
        'grid_mapping_name': 'polar_stereographic',
        'straight_vertical_longitude_from_pole': 0.0,
        'latitude_of_projection_origin': -90.0,
        'standard_parallel': -71.0,
        'false_easting': 0.0,
        'false_northing': 0.0,
        'semi_major_axis': 6378137.0,
        'inverse_flattening': 298.257223563,
        'epsg_code': 'EPSG:3031',
    },
}

# Upper bound applied to ts (ice surface temperature cannot exceed the melting point)
TS_MAX = 273.15

# Unit conversions the pipeline knows how to do: (src_units, dest_units)
SUPPORTED_CONVERSIONS = {('mmwe', 'kg m-2 s-1')}


def add_crs(ds, icesheet):
    """Add the CF 'crs' grid-mapping variable for the given ice sheet and
    point every data variable (except time_bnds) at it."""
    if icesheet not in CRS_ATTRS:
        raise ValueError(f"ERROR: No CRS defined for icesheet {icesheet}")
    ds['crs'] = xr.DataArray(np.int32(0), attrs=dict(CRS_ATTRS[icesheet]))
    for var in ds.data_vars:
        if var not in ('crs', 'time_bnds'):
            ds[var].attrs['grid_mapping'] = 'crs'
    return ds


def check_units(src_units, dest_units, var):
    """Fail early if the source units differ from the destination units and
    no conversion is implemented for that pair."""
    if src_units == dest_units:
        return
    if (src_units, dest_units) not in SUPPORTED_CONVERSIONS:
        raise ValueError(
            f"ERROR: No unit conversion implemented for {var}: '{src_units}' -> '{dest_units}'. "
            f"Supported conversions: {sorted(SUPPORTED_CONVERSIONS)}"
        )


def get_source_calendar(ds):
    """Return the calendar of the source time axis (read with decode_times=False).
    Defaults to 'standard' if the file does not say."""
    cal = 'standard'
    if 'time' in ds.variables:
        cal = ds['time'].attrs.get('calendar', 'standard')
    cal = str(cal).lower()
    if cal == 'gregorian':
        cal = 'standard'
    return cal


def seconds_in_period(year, month=None, calendar='standard'):
    """Seconds in a given month (or whole year if month is None) for a cftime calendar."""
    if month is None:
        start = cftime.datetime(year, 1, 1, calendar=calendar)
        end = cftime.datetime(year + 1, 1, 1, calendar=calendar)
    else:
        start = cftime.datetime(year, month, 1, calendar=calendar)
        end = (cftime.datetime(year + 1, 1, 1, calendar=calendar) if month == 12
               else cftime.datetime(year, month + 1, 1, calendar=calendar))
    return (end - start).total_seconds()

def create_target_grid(icesheet, res):
    """
    Creates the target grid for regridding for AIS or GIS
    """
    if icesheet=='AIS':
        x_coords = np.arange(-3040000, 3040000+res,res)
        y_coords = np.arange(-3040000, 3040000+res,res)

        ds_target = xr.Dataset(
            data_vars=dict(
                dummy=(["y", "x"], np.zeros((y_coords.shape[0], x_coords.shape[0]))),
            ),
            coords=dict(
                x=("x", x_coords),
                y=("y", y_coords),
            ),
        )
        ds_target2 =  add_coords(ds_target, 3031)
    else:
        x_coords = np.arange(-720000, 960000+res,res)
        y_coords = np.arange(-3450000, -570000+res,res)

        ds_target = xr.Dataset(
            data_vars=dict(
                dummy=(["y", "x"], np.zeros((y_coords.shape[0], x_coords.shape[0]))),
            ),
            coords=dict(
                x=("x", x_coords),
                y=("y", y_coords),
            ),
        )
        ds_target2 =  add_coords(ds_target, 3413)

    return ds_target2  

def month_bounds(times, units='days since 1850-01-01 00:00:00'):
    starts, ends = [], []
    for t in times:
        if isinstance(t, np.datetime64):
            t = pd.Timestamp(t)
        start = cftime.datetime(t.year, t.month, 1, calendar='standard')
        if t.month == 12:
            end = cftime.datetime(t.year + 1, 1, 1, calendar='standard')
        else:
            end = cftime.datetime(t.year, t.month + 1, 1, calendar='standard')
        end = end - timedelta(days=1)
        starts.append(start)
        ends.append(end)
    starts_num = cftime.date2num(starts, units=units, calendar='standard')
    ends_num   = cftime.date2num(ends,   units=units, calendar='standard')
    return np.stack([starts_num, ends_num], axis=1)

def year_bounds(times, units='days since 1850-01-01 00:00:00'):
    starts, ends = [], []
    for t in times:
        start = cftime.datetime(t.year, 1, 1, calendar='standard')
        end = cftime.datetime(t.year, 12, 31, calendar='standard')
        starts.append(start)
        ends.append(end)
    starts_num = cftime.date2num(starts, units=units, calendar='standard')
    ends_num   = cftime.date2num(ends,   units=units, calendar='standard')
    return np.stack([starts_num, ends_num], axis=1)

def configure_variables(ds, old_var, new_var):
    try: 
        for var in ['lat','lon','lat_b','lon_b']:
            ds = ds.drop_vars([var])
    except: x=1
    return ds.rename({old_var:new_var})

def convert_mmwe_flux(ds, monthly=True, calendar='standard'):
    """Convert mm w.e. per month (monthly=True) or per year (monthly=False)
    to a flux in kg m-2 s-1 (1 mm w.e. = 1 kg m-2).

    The length of each month/year is taken from the *source* calendar, since
    that is the calendar the accumulated totals were produced on
    (e.g. a 'noleap' GCM never has a 29-day February)."""
    num_seconds = []
    for d in ds.time.values:
        if monthly:
            num_seconds.append(seconds_in_period(d.year, d.month, calendar))
        else:
            num_seconds.append(seconds_in_period(d.year, None, calendar))
    factor = xr.DataArray(np.array(num_seconds), dims='time', coords={'time': ds.time})
    return ds / factor


# Source file extensions the pipeline can read
SOURCE_EXTENSIONS = ('.nc', '.nc4', '.nc.gz', '.nc4.gz')

def strip_extension(filename):
    """Base name without the NetCDF / gzip extension (e.g. 'smb_1995.nc.gz' -> 'smb_1995')."""
    name = os.path.basename(filename)
    for ext in sorted(SOURCE_EXTENSIONS, key=len, reverse=True):
        if name.endswith(ext):
            return name[:-len(ext)]
    return name

def list_source_files(folder):
    """Sorted list of readable source files in `folder`; anything else is reported and skipped."""
    all_files = sorted(f for f in glob(os.path.join(folder, '*')) if os.path.isfile(f))
    files = [f for f in all_files if f.endswith(SOURCE_EXTENSIONS)]
    ignored = [os.path.basename(f) for f in all_files if f not in files]
    if ignored:
        print(f'     Ignoring {len(ignored)} non-NetCDF file(s) in {folder}: {ignored[:5]}{" ..." if len(ignored) > 5 else ""}')
    return files

def find_year_from_filename(filename):
    """Year (1800-2399) in a source file name. Uses the last match, ignoring numbers that
    are part of a resolution such as '2000m' or '2000km'."""
    pattern = r'(?<!\d)((?:18|19|20|21|22|23)\d{2})(?!\d)(?!k?m(?![A-Za-z]))'
    matches = re.findall(pattern, strip_extension(filename))
    if len(matches) >= 1:
        return int(matches[-1])
    else:
        raise ValueError(f"ERROR: Could not find year from file name: {filename}")

def find_yearrange_from_filename(filename):
    """(start, end) years from a gradient file name containing e.g. '1950-2014'."""
    pattern = r'(?<!\d)(\d{4})-(\d{4})(?!\d)'
    matches = re.findall(pattern, os.path.basename(filename))
    if len(matches) == 1:
        return int(matches[0][0]), int(matches[0][1])
    else:
        raise ValueError(f"ERROR: Could not find a single year range (YYYY-YYYY) in file name: {filename}")

def is_complete_output(path):
    """True if `path` exists and is a fully written output file (readable and has time_bnds,
    which is the last thing written). Partial files from a crashed run return False."""
    if not os.path.exists(path):
        return False
    try:
        with netCDF4.Dataset(path, 'r') as nc:
            return 'time_bnds' in nc.variables
    except Exception:
        return False

def check_on_target_grid(ds, target_grid, filename):
    """Used when regrid = no: the source must already be on the ISMIP output grid."""
    for c in ['x', 'y']:
        if c not in ds.coords or ds[c].size != target_grid[c].size or \
                not np.allclose(ds[c].values, target_grid[c].values):
            raise ValueError(
                f"ERROR: regrid = no, but {filename} is not on the ISMIP {c}-grid. "
                f"Set regrid = yes, or provide data already on the target grid.")

def add_time_monthly(ds, year):
    """Set the time axis to the 15th of each month of `year` (standard calendar,
    which is the calendar of all output files)."""
    time_array = [cftime.datetime(year, month, 15, calendar='standard') for month in range(1, 13)]
    ds['time'] = np.array(time_array, dtype=object)
    return ds

def add_time_annual(ds, syear, eyear):
    """Set the time axis to 31 December of each year from `syear` (standard calendar)."""
    num_years = len(ds.time)
    time_array = [
        cftime.datetime(syear + i, 12, 31, calendar='standard')
        for i in range(num_years)
    ]
    ds['time'] = np.array(time_array, dtype=object)
    return ds

def update_attributes(ds, var, res=None, global_attrs=None):
    """Set variable attributes from attrs/var_attributes.json, x/y attributes,
    and global attributes.

    res: output resolution in m (sets 'spatial_resolution'); None leaves it unchanged.
    global_attrs: dict of global attributes (e.g. 'source', 'comment');
                  None leaves any existing global attributes unchanged."""

    with open(os.path.join(ATTRS_DIR, 'var_attributes.json'), 'r') as f:
        attr_map = json.load(f)

    if var in attr_map:
        ds[var].attrs = dict(attr_map[var])

    ds.y.attrs = {
        'long_name': 'Cartesian y-coordinate',
        'standard_name': 'projection_y_coordinate',
        'units': 'meter',
        'axis': 'Y'
    }

    ds.x.attrs = {
        'long_name': 'Cartesian x-coordinate',
        'standard_name': 'projection_x_coordinate',
        'units': 'meter',
        'axis': 'X'
    }

    if res is not None:
        ds.attrs['spatial_resolution'] = f'{res} m'
    if global_attrs:
        ds.attrs.update(global_attrs)

    return ds



def save_netdf(ds, outpath, icesheet, gradients=False):
    time_units = 'days since 1850-01-01 00:00:00'

    day1850 = cftime.datetime(1850, 1, 1)
    time_int = [(t - day1850).days for t in ds.time.values]
    if gradients==False:
        time_bnds_data = month_bounds(ds.time.values)  # compute before overwriting time
    else:
        time_bnds_data = year_bounds(ds.time.values)  # compute before overwriting time
    ds['time'] = time_int
    ds.time.attrs.update({
            'standard_name': 'time',
            'long_name': 'time',
            'axis': 'T',
            'units': time_units,
            'calendar': 'standard',
            'bounds': 'time_bnds',
    })

    ds = add_crs(ds, icesheet)
    encoding_dict = make_encoding(ds, ['x', 'y', 'time'])

    # Write to a temporary file first and rename at the end, so a crash never leaves a
    # half-written file behind that later runs would mistake for finished output.
    tmp_path = outpath + '.part'
    ds.to_netcdf(tmp_path, encoding=encoding_dict, unlimited_dims=['time'])
    append_time_bnds(tmp_path, time_bnds_data, time_units)
    os.replace(tmp_path, outpath)

def append_time_bnds(path, time_bnds_data, time_units='days since 1850-01-01 00:00:00'):
    """Append a time_bnds variable to an existing NetCDF file using netCDF4 directly."""
    with netCDF4.Dataset(path, 'a') as nc:
        if 'nv' not in nc.dimensions:
            nc.createDimension('nv', 2)
        tb = nc.createVariable('time_bnds', 'f8', ('time', 'nv'))
        tb[:] = time_bnds_data
        tb.units = time_units
        tb.calendar = 'standard'
        tb.long_name = 'time bounds'

def make_encoding(ds, coords):
    """Compressed float32 encoding for data variables; no fill value on
    coordinates; 'crs' kept as a plain int32 scalar."""
    encoding_dict = {
        var: {"zlib": True, "complevel": 5, 'shuffle': True, 'dtype': 'float32',
              '_FillValue': FILL_VALUE, 'missing_value': FILL_VALUE}
        for var in ds.data_vars if var != 'crs'
    }
    for coord in coords:
        if coord in ds.coords or coord in ds.data_vars:
            encoding_dict[coord] = {'_FillValue': None}
    if 'crs' in ds.data_vars:
        encoding_dict['crs'] = {'dtype': 'int32', '_FillValue': None}
    return encoding_dict

def add_coords(ds, epsg_code):
    def create_bounds(x,y,dx,dy):
        x_b = np.append(x - dx/2, x[-1] + dx/2)
        y_b = np.append(y - dy/2, y[-1] + dy/2)
        X_b, Y_b = np.meshgrid(x_b, y_b)
        return X_b,Y_b
    if epsg_code == 3031 or epsg_code==3413:
        proj = pyproj.Proj(f"EPSG:{epsg_code}")
        x = ds['x'].values
        y = ds['y'].values
        dx = x[1] - x[0]
        dy = y[1] - y[0]
        X, Y = np.meshgrid(x, y)
        lon, lat = proj(X, Y, inverse=True)
        X_b, Y_b = create_bounds(x,y,dx,dy)
        lon_b, lat_b = proj(X_b, Y_b, inverse=True)
        return ds.assign_coords({
            "lon": (('y', 'x'), lon),
            "lat": (('y', 'x'), lat),
            "lon_b": (("y_b", "x_b"), lon_b),
            "lat_b": (("y_b", "x_b"), lat_b)
        })
    elif epsg_code == 4326:
        lon = ds['lon'].values
        lat = ds['lat'].values
        d_lon = lon[1] - lon[0]
        d_lat = lat[1] - lat[0]
        lon_b_2d, lat_b_2d = create_bounds(lon,lat,d_lon,d_lat)

        return ds.assign_coords({
            "lon_b": (("lat_b", "lon_b"), lon_b_2d),
            "lat_b": (("lat_b", "lon_b"), lat_b_2d)
        })
    else: raise ValueError(f"ERROR: Functionality for EPSG: {epsg_code} not yet implimented")

def make_regridder(source, target, method, reuse_weights, weights_path, periodic = True):
    return xe.Regridder(
        source, 
        target, 
        method=method,
        unmapped_to_nan=True,
        reuse_weights=reuse_weights,
        filename=weights_path,
        periodic = periodic
    )

def copy_last_year(dirr, var, last_file, icesheet, months = True):
    print(dirr, var)
    files, missing = [], []
    for year in np.arange(2290,2300):
        found = glob(f'{dirr}/{var}_*_{year}.nc')
        if found:
            files.append(found[0])
        else:
            missing.append(int(year))
    if missing:
        raise FileNotFoundError(
            f"ERROR: Cannot build year 2300 for {var}: missing output for years {missing} in {dirr}")

    #print(files)   
    ds = xr.open_mfdataset(files, use_cftime=True, chunks={'time': 1})
    try:
        ds = ds.drop_vars(['time_bnds'])
    except:
        x=0
    if months:
        ds = ds.groupby(ds.time.dt.month).mean().compute()
        ds = ds.rename({'month':'time'})
        ds['time'] = [cftime.datetime(2300, month, 15) for month in range(1, 13)]
    else:
        ds = ds.mean(dim = 'time').compute()
        new_time = [cftime.datetime(2300, 12, 31)]
        ds = ds.expand_dims({'time': new_time})

    # Keep the global attributes inherited from the 2290-2299 files and note how 2300 was made
    note = 'Year 2300 computed as average of years 2290-2299'
    existing = ds.attrs.get('comment', '')
    ds.attrs['comment'] = f'{existing}\n{note}' if existing else note
    if months:
        save_netdf(ds, dirr+last_file, icesheet)
    else:
        save_netdf(ds, dirr+last_file, icesheet, gradients = True)

def apply_src_mask(ds, var, mask_file):
    """
    Apply the source ice sheet mask to a dataset variable, setting values
    outside the mask to NaN. Does NOT fill NaNs — they are intentionally
    left so the conservative regridder can handle them via renormalization.
    """
    if os.path.exists(mask_file):
        with xr.open_dataset(mask_file) as mask:
            mask_values = mask.mask.values
        if mask_values.shape != ds[var].shape[-2:]:
            raise ValueError(
                f"Source mask {os.path.basename(mask_file)} has shape {mask_values.shape} but the source "
                f"data has shape {ds[var].shape[-2:]} (y, x); the mask must be on the source grid")
        ds[var] = ds[var].where(mask_values != 0)
        return ds
    else:
        print("please provide a mask file for the source dataset")
        raise ValueError(f"ERROR: Could not find {mask_file}")


def masked_conservative_regrid(regridder, ds, var):

    """
    Conservative regrid that correctly handles NaN/masked source cells via
    renormalization. Avoids artifacts at ice sheet edges by never letting
    off-ice fill values contaminate the area-weighted average.

    Approach: regrid (data * valid) and (valid) separately, then divide.
    This is equivalent to xesmf's skipna but works on any version.
    """
    data = ds[var].values.copy()          # (time, y, x)
    valid = (~np.isnan(data)).astype(float)
    data_filled = np.where(np.isnan(data), 0.0, data)

    # Build two temporary datasets for the pair of regrid calls
    ds_data = ds.copy(deep=True)
    ds_data[var].values[:] = data_filled

    ds_valid = ds.copy(deep=True)
    ds_valid[var].values[:] = valid

    ds_out_data = regridder(ds_data, keep_attrs=True)
    ds_out_valid = regridder(ds_valid, keep_attrs=True)

    weight = ds_out_valid[var].values
    # Where weight > 0, renormalize; elsewhere leave as NaN
    result = ds_out_data[var].values / np.where(weight > 0, weight, np.nan)

    ds_out = ds_out_data.copy(deep=True)
    ds_out[var].values[:] = result
    return ds_out


def fill_nearest_output(ds, var, mask_file):
    """
    After regridding, fill any NaN values that fall within the output mask
    (which includes a small buffer zone beyond the strict ice sheet edge)
    using nearest-neighbor interpolation. Then apply the output mask so
    that everything outside the buffer is set to NaN.
    """
    if os.path.exists(mask_file):
        mask_ds = xr.open_dataset(mask_file)
        output_mask = mask_ds.mask.values  # 1 inside buffer, 0 outside

        data = ds[var].values.copy()  # (time, y, x)
        for t in range(data.shape[0]):
            slice_2d = data[t]
            nan_in_grid = np.isnan(slice_2d)

            # Only bother if there are NaNs inside the output mask
            fill_region = nan_in_grid & (output_mask == 1)
            if np.any(fill_region) and not np.all(nan_in_grid):
                # Find nearest valid neighbor for every NaN cell
                ind = ndimage.distance_transform_edt(
                    nan_in_grid, return_distances=False, return_indices=True
                )
                filled = slice_2d[tuple(ind)]
                # Apply fill only inside the output mask buffer
                data[t] = np.where(fill_region, filled, slice_2d)

        ds[var] = ds[var].copy(data=data)
        # Apply the output mask — zeros out everything outside the buffer
        return ds.where(output_mask == 1)
    else:
        print("please provide mask file for output")
        raise ValueError(f"ERROR: Could not find {mask_file}")
                        