import configparser
from dataclasses import dataclass
import json
import os
import re

# All relative paths (config.ini, attrs/, weights/, masks/) are resolved against the
# repository folder, so the pipeline works no matter which directory it is launched from.
REPO_DIR = os.path.dirname(os.path.abspath(__file__))
ATTRS_DIR = os.path.join(REPO_DIR, 'attrs')
DEFAULT_CONFIG = os.path.join(REPO_DIR, 'config.ini')


def find_attrs_file(method):
    """Attribute file for a method. One file per method is enough: for a method name with a
    resolution suffix (e.g. 'SDBN1-1000m') attrs/SDBN1-1000m.json is used if it exists,
    otherwise attrs/SDBN1.json."""
    candidates = [method]
    base = re.sub(r'-\d+(?:\.\d+)?k?m$', '', method)
    if base != method:
        candidates.append(base)
    for name in candidates:
        path = os.path.join(ATTRS_DIR, f'{name}.json')
        if os.path.exists(path):
            return path
    raise FileNotFoundError(
        f"ERROR: No attribute file for method '{method}'. Looked for: "
        + ', '.join(f'attrs/{n}.json' for n in candidates))


def resolve_dir(path):
    """Make a directory path absolute (relative paths are taken relative to the
    repository folder) and make sure it ends with '/' (paths are joined by concatenation)."""
    path = os.path.expanduser(path.strip())
    if not os.path.isabs(path):
        path = os.path.join(REPO_DIR, path)
    return os.path.join(os.path.normpath(path), '')

# Define the structure and expected types of your config
@dataclass
class RegridConfig:
    icesheet: str
    res: int
    weights_path: str
    masks_path: str
    NUM_WORKERS: int
    regrid_scheme: str

    src_dir: str
    src_epsg: int
    gcm: str
    scenario: str
    method: str
    src_mask: str
    attrs_file: str

    out_dir: str
    scratch_dir: str
    var_list: list
    version: int

    grad_dir: str
    grad_var_list: str
    
    gradients: bool
    regrid: bool
    climatology: bool
    anomalies: bool

    global_attrs: dict

def read_config_file(config_path=None):
    config_path = os.path.abspath(config_path or DEFAULT_CONFIG)
    if not os.path.exists(config_path):
        raise FileNotFoundError(f"ERROR: Config file not found: {config_path}")
    config = configparser.ConfigParser()
    config.read(config_path)
    for section in ['Regridding', 'Source', 'Output', 'Gradients', 'Cases']:
        if section not in config:
            raise ValueError(f"ERROR: Config file {config_path} is missing the [{section}] section")
    print(f'Using config file: {config_path}')

    # Regridding information
    weights_dir = resolve_dir(config['Regridding']['weights_dir'])
    masks_dir = resolve_dir(config['Regridding']['masks_dir'])
    regrid_scheme = config['Regridding']['regrid_scheme']
    icesheet = config['Regridding']['icesheet']
    if icesheet == 'GIS': 
        icesheet = 'GrIS'
    if icesheet not in ['AIS', 'GrIS']:
        raise ValueError("Ice sheet must be AIS or GrIS")
    if icesheet == 'AIS': res = config.getint('Regridding', 'target_res', fallback=2000)
    elif icesheet == 'GrIS': res = config.getint('Regridding', 'target_res', fallback=1000)
    # num_workers: if not set, use the CPUs Slurm gave the job (SLURM_CPUS_PER_TASK), else 1
    slurm_cpus = os.environ.get('SLURM_CPUS_PER_TASK')
    num_workers = config.getint('Regridding', 'num_workers', fallback=int(slurm_cpus) if slurm_cpus else 1)
    if slurm_cpus and num_workers != int(slurm_cpus):
        print(f'WARNING: num_workers = {num_workers} but Slurm allocated {slurm_cpus} CPUs (--cpus-per-task)')
    
    # Source information
    src_dir = resolve_dir(config['Source']['src_dir'])
    gcm = config['Source']['gcm']
    scenario = config['Source']['scenario']
    method = config['Source']['method'] 
    attrs_file = find_attrs_file(method)
    print(f'Using attribute file: {attrs_file}')
    with open(attrs_file, 'r') as f:
        j = json.load(f)
        try: 
            src_epsg = int(j['epsg'][icesheet])
        except ValueError: 
            raise ValueError('Source epsg not properly defined in attribute file - must be an integer')
        # Global 'source' attribute: who produced the source dataset (set per method in attrs/<method>.json)
        source_attr = j.get('source')
        if not source_attr:
            print(f"WARNING: no 'source' entry in {attrs_file} - using the method name as the source attribute")
            source_attr = method
    
    # Output information
    scratch_dir = resolve_dir(config['Output']['scratch_dir'])
    out_dir = resolve_dir(config['Output']['output_dir'])
    version = config.getint('Output', 'version', fallback=1)
    # Global 'comment' attribute: who prepared the files (set in config.ini)
    comment_attr = config.get('Output', 'comment', fallback='Prepared for ISMIP7 using xesmf')
    global_attrs = {'source': source_attr, 'comment': comment_attr}
    varlist_str = config.get('Output', 'var_list')
    var_list = [v.strip() for v in varlist_str.split(',') if v.strip()]
    
    # Gradient information
    grad_dir = f'{src_dir}Gradients/'
    grad_varlist_str = config['Gradients']['gradients_var_list']
    grad_var_list = [v.strip() for v in grad_varlist_str.split(',') if v.strip()]
    
    #Boolean cases
    regrid = config.getboolean('Cases', 'regrid', fallback=True)
    gradients = config.getboolean('Cases', 'gradients', fallback=False)
    climatology = config.getboolean('Cases', 'climatology', fallback=False)
    anomalies = config.getboolean('Cases', 'anomalies', fallback=False)

    weights_path = f'{weights_dir}{icesheet}_{method}_{res}_{regrid_scheme}_weights.nc'
    masks_path = f'{masks_dir}{icesheet}_mask_ISMIP_{res}.nc'
    src_mask = f'{masks_dir}{icesheet}_mask_{method}.nc'

    # Create the folders the pipeline writes to (masks must already exist - they are inputs)
    for d in [weights_dir, scratch_dir, out_dir]:
        os.makedirs(d, exist_ok=True)

    if not gradients: grad_var_list = []
    print('Variables to process:', var_list)
    print('Variables to process gradients:', grad_var_list)

    # Return the populated Dataclass object directly
    return RegridConfig(
        icesheet=icesheet,
        res=res,
        weights_path=weights_path,
        masks_path=masks_path,
        NUM_WORKERS=num_workers,
        regrid_scheme=regrid_scheme, 

        src_dir=src_dir,
        src_epsg=src_epsg,
        gcm=gcm,
        scenario=scenario,
        method=method,
        src_mask = src_mask,
        attrs_file = attrs_file,

        out_dir=out_dir,
        scratch_dir=scratch_dir,
        var_list=var_list,
        version=version,

        grad_dir=grad_dir,
        grad_var_list=grad_var_list,
        
        gradients=gradients,
        regrid=regrid,
        climatology=climatology,
        anomalies=anomalies,

        global_attrs=global_attrs,
    )