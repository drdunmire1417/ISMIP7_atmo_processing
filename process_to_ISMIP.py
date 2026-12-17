"""Process downscaled atmospheric forcing to the ISMIP7 grid and file conventions.

Usage:
    python process_to_ISMIP.py [path/to/config.ini]

If no config file is given, config.ini in the repository folder is used.
The script exits with status 1 if any file or step failed (a summary is printed at the end).
"""
import os
import sys
import json
from glob import glob
from concurrent.futures import ProcessPoolExecutor
from config_reader import read_config_file, ATTRS_DIR
from DataRegridder import DataRegridder
from GradientRegridder import GradientRegridder
from Climatology import Climatology
from Anomalies import Anomalies
from regridding_fns import copy_last_year, list_source_files, is_complete_output
import xarray as xr
import warnings
warnings.filterwarnings("ignore", category=DeprecationWarning)
warnings.filterwarnings("ignore", category=xr.SerializationWarning)

# Scenarios that run to 2300 (year 2300 is filled with the 2290-2299 mean)
SCENARIOS_TO_2300 = ['ssp126', 'ssp534-over', 'ssp585']
# Variables for which anomalies are computed
ANOMALY_VARS = ['acabf', 'tas', 'ts']

_worker_regridder = None

def initialize_worker(config, var): #Initializes the DataRegridder class locally on each CPU core.
    global _worker_regridder
    _worker_regridder = DataRegridder(config, var)

def wrapper_regrid(filepath):
    return _worker_regridder.regrid_single_file(filepath)


def check_inputs(config):
    """Fail early, before any processing, if required input files are missing."""
    needs_masks = any(v != '' for v in config.var_list) or config.gradients
    if needs_masks and not os.path.exists(config.masks_path):
        raise FileNotFoundError(f"ERROR: Output mask not found: {config.masks_path}")
    needs_src_mask = any(v != '' for v in config.var_list) or (config.gradients and config.icesheet == 'GrIS')
    if needs_src_mask and not os.path.exists(config.src_mask):
        raise FileNotFoundError(f"ERROR: Source mask not found: {config.src_mask}")


def process_variable(my_config, var, failures):
    """Steps 1-4 for one variable. Problems are added to `failures`; returns nothing."""
    print('\nWorking on variable:', var)
    with open(os.path.join(ATTRS_DIR, f'{my_config.method}.json'), 'r') as f:
        j = json.load(f)
    if var not in j:
        failures.append((var, 'setup', f"'{var}' is not defined in attrs/{my_config.method}.json"))
        return
    src_dir = f"{my_config.src_dir}{j[var]['src_folder']}/"
    print(src_dir)
    source_files = list_source_files(src_dir)
    if not source_files:
        failures.append((var, 'setup', f'No source files (.nc, .nc4, .gz) found in {src_dir}'))
        return
    local_pipeline = DataRegridder(my_config, var)

    ## 1 - Compute weights if necessary
    if my_config.regrid:
        if os.path.exists(my_config.weights_path):
            print("Weights file already exists")
        else:
            print("Weights file does not exist")
            print("\n### -------------- STEP 1 Compute weights -------------- ###\n")
            print(f"Loading source grid from: {src_dir}")
            print("Computing Weights ... ...")
            local_pipeline.compute_weights(source_files[0])

    ## 2 - Regrid or process files in folder
    print("\n### -------------- STEP 2 Regrid files -------------- ###\n")
    NUM_WORKERS = my_config.NUM_WORKERS
    print(f"Starting parallel processing of {len(source_files)} files on {NUM_WORKERS} cores... ")
    counts = {'ok': 0, 'skipped': 0, 'error': 0}
    with ProcessPoolExecutor(max_workers=NUM_WORKERS,
                             initializer=initialize_worker,
                             initargs=(my_config, var)) as executor:
        futures = {executor.submit(wrapper_regrid, fp): fp for fp in source_files}
        for future, fp in futures.items():
            try:
                status, filename, msg = future.result()
            except Exception as e:  # e.g. a worker failed to start
                status, filename, msg = 'error', os.path.basename(fp), f'{type(e).__name__}: {e}'
            counts[status] += 1
            if status == 'ok':
                print(f'     Done: {filename}')
            elif status == 'error':
                print(f'     ERROR on {filename}: {msg}')
                failures.append((var, filename, msg))
    print(f"     {counts['ok']} processed, {counts['skipped']} already existed, {counts['error']} failed")
    if counts['error']:
        print(f'     Skipping the remaining steps for {var} because some files failed')
        return

    out_dir = f'{my_config.out_dir}{my_config.icesheet}/{my_config.gcm}/{my_config.scenario}/{my_config.method}/{var}/v{my_config.version}/'
    if my_config.scenario in SCENARIOS_TO_2300:
        last_file = f'{var}_{my_config.icesheet}_{my_config.gcm}_{my_config.scenario}_{my_config.method}_v{my_config.version}_2300.nc'
        if not is_complete_output(out_dir + last_file):
            try:
                copy_last_year(out_dir, var, last_file, my_config.icesheet)
            except Exception as e:
                failures.append((var, 'year 2300', str(e)))
                return

    # 3 Compute climatology if scenario = historical
    if my_config.scenario == 'historical' and my_config.climatology:
        print("\n### -------------- STEP 3 Climatology -------------- ###\n")
        print("Computing Climatology ... ")
        try:
            clim = Climatology(var, my_config.icesheet, my_config.res, my_config.gcm, my_config.method, my_config.version, my_config.out_dir)
            files = clim.get_climatology_files()
            climatology = clim.compute_climatology(files)
            clim.save_climatology(climatology)
        except Exception as e:
            failures.append((var, 'climatology', str(e)))
            return

    # 4 compute anomalies
    if my_config.anomalies and var in ANOMALY_VARS:
        print("\n### -------------- STEP 4 Anomalies -------------- ###\n")
        print("Computing Anomalies ... ")
        try:
            anom = Anomalies(var, my_config.icesheet, my_config.gcm, my_config.method, my_config.scenario, my_config.version, my_config.out_dir)
            clim = anom.get_climatology()
        except Exception as e:
            failures.append((var, 'anomalies', str(e)))
            return
        files = sorted(glob(f'{out_dir}*.nc'))
        print(f"Starting parallel anomaly processing of {len(files)} files on {NUM_WORKERS} cores... ")
        with ProcessPoolExecutor(max_workers=NUM_WORKERS) as executor:
            futures = {executor.submit(anom.compute_anomalies_file, clim, f): f for f in files}
            for future, f in futures.items():
                try:
                    future.result()
                except Exception as e:
                    print(f'     ERROR on anomaly for {os.path.basename(f)}: {e}')
                    failures.append((f'{var}-anomaly', os.path.basename(f), f'{type(e).__name__}: {e}'))
        print("Done!")


def process_gradient(my_config, var, failures):
    """Step 5 for one variable. Problems are added to `failures`."""
    print('Working on variable:', var)
    try:
        gradient_regridder = GradientRegridder(my_config, var)
        gradient_regridder.regrid_gradients()
        if my_config.scenario in SCENARIOS_TO_2300:
            out_dir = f'{my_config.out_dir}{my_config.icesheet}/{my_config.gcm}/{my_config.scenario}/{my_config.method}/d{var}dz/v{my_config.version}/'
            last_file = f'd{var}dz_{my_config.icesheet}_{my_config.gcm}_{my_config.scenario}_{my_config.method}_v{my_config.version}_2300.nc'
            if not is_complete_output(out_dir + last_file):
                copy_last_year(out_dir, f'd{var}dz', last_file, my_config.icesheet, months=False)
    except Exception as e:
        print(f'     ERROR on gradients for {var}: {e}')
        failures.append((f'd{var}dz', 'gradients', f'{type(e).__name__}: {e}'))


def main():
    print("\nReading config file...")
    config_path = sys.argv[1] if len(sys.argv) > 1 else None
    my_config = read_config_file(config_path)
    check_inputs(my_config)

    failures = []
    for var in my_config.var_list:
        if var != '':
            process_variable(my_config, var, failures)

    ## 5 - Regrid gradients
    if my_config.gradients:
        print("\n### -------------- STEP 5 Regridding Gradients -------------- ###\n")
        print("Processing Gradients ... ")
        for var in my_config.grad_var_list:
            if var != '':
                process_gradient(my_config, var, failures)

    print("\n### -------------- SUMMARY -------------- ###\n")
    if failures:
        print(f'{len(failures)} problem(s):')
        for var, item, msg in failures:
            print(f'  [{var}] {item}: {msg}')
        sys.exit(1)
    print('All steps completed without errors.')


if __name__ == '__main__':
    main()
