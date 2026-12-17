# ISMIP7 atmospheric forcing processing

This package turns downscaled surface mass balance (SMB) and atmospheric model output
(for example SDBN1 or dEBM2) into ISMIP7 atmospheric forcing files for the Greenland
(GrIS) and Antarctic (AIS) ice sheets. It:

1. regrids the source data onto the ISMIP7 polar stereographic grids,
2. converts units, fills a buffer zone around the ice sheet and applies the ISMIP7 mask,
3. writes CF-compliant NetCDF files with ISMIP7 variable names and file naming,
4. optionally computes the 1960–1989 climatology, anomalies relative to it, and elevation
   gradients (`d<var>dz`), and extends the scenarios that run to 2300 (`ssp126`,
   `ssp534-over`, `ssp585`) with a year-2300 file.

---

## Contents

- [Quick start](#quick-start)
- [Installation](#installation)
- [Input data](#input-data)
- [Attribute file: attrs/\<method\>.json](#attribute-file-attrsmethodjson)
- [Mask files](#mask-files)
- [Configuration](#configuration)
- [Running](#running)
- [Output](#output)
- [What the processing does](#what-the-processing-does)
- [Reruns, failures and troubleshooting](#reruns-failures-and-troubleshooting)
- [Known limitations](#known-limitations)
- [License](#license)

---

## Quick start

```bash
git clone https://github.com/drdunmire1417/ISMIP7_atmo_processing.git
cd ISMIP7_atmo_processing
conda env create -f environment.yml
conda activate ismip7-atmo

cp config.example.ini config.ini          # then edit config.ini
# put the two mask files in masks/ (see "Mask files")
python process_to_ISMIP.py                # or: python process_to_ISMIP.py my_run.ini
```

On a Slurm cluster:

```bash
cp run_processing.example.slurm run_processing.slurm   # then edit it for your cluster
sbatch run_processing.slurm config.ini
```

---

## Installation

The pipeline needs Python 3.11 and [xESMF](https://xesmf.readthedocs.io/), which depends on
ESMF. ESMF is only available from **conda-forge**, not from pip, so use conda or mamba:

```bash
conda env create -f environment.yml      # creates an environment called "ismip7-atmo"
conda activate ismip7-atmo
```

If you run inside a container (e.g. Apptainer) that has its own conda installation, ESMF
needs the `ESMFMKFILE` environment variable, which conda normally sets for you:

```bash
export APPTAINERENV_ESMFMKFILE="/opt/conda/lib/esmf.mk"   # path inside the container
```

`run_processing.example.slurm` contains both a conda and an Apptainer option.

---

## Input data

### Monthly fields

`src_dir` (set in the config file) must contain one sub-folder per variable. The sub-folder
name is `src_folder` in the attribute file (see below):

```
<src_dir>/
├── runoff/                 # src_folder for mrro (SDBN1 example)
│   ├── runoff.1850.CESM2-WACCM_historical_r1i1p1f1.GrIS.1km.MM.nc
│   ├── runoff.1851.CESM2-WACCM_historical_r1i1p1f1.GrIS.1km.MM.nc
│   └── ...
├── smb_rec/                # src_folder for acabf
├── t2m/                    # src_folder for tas
└── Gradients/              # only needed for gradients (see below)
```

Requirements for each source file:

- **One year per file, exactly 12 monthly time steps** (January–December).
- **The year must be in the file name**, e.g. `runoff.1850.….nc` or `tas_1995.nc`. The last
  four-digit number from 1800–2399 in the name is used. Numbers that are part of a resolution,
  such as `2000m` or `1km`, are ignored. The time values stored in the file are **not** used:
  output times are rebuilt from the year in the name. Some SDBN1 files store all-zero times,
  and that is fine.
- File extensions: `.nc`, `.nc4`, `.nc.gz` or `.nc4.gz`. Gzipped files are decompressed into
  `scratch_dir` one at a time. Other files in the folder (READMEs, etc.) are listed and ignored.
- The variable name is `src_var` from the attribute file.
- For `regrid = yes` the grid must have 1-D `x` and `y` coordinates in EPSG:3413 (GrIS) or
  EPSG:3031 (AIS), or 1-D `lon`/`lat` for EPSG:4326 (see [Known limitations](#known-limitations)).
- The time variable's `calendar` attribute (e.g. `noleap`, `360_day`, `proleptic_gregorian`) is
  used to get month lengths for unit conversion. If it is missing, `standard` is assumed.

### Gradient files

Gradient files go in `<src_dir>/Gradients/`. Their names must start with `grad_file_name` from
the attribute file and contain the year range as `YYYY-YYYY`, for example
`runoff_reg_1950-2014_CESM2-WACCM_historical_r1i1p1f1_GrIS_1km_f25cells_YY.nc`. Each file must
have **one value per year**: a file named `1950-2014` must have 65 time steps.

> **GrIS note:** some SDBN1 Greenland gradient files have broken `y` coordinates (the tail of
> the `y` array is zero). For GrIS, the pipeline therefore always takes `x`/`y` from the
> **source mask**, which must be on the same grid as the gradient file. A size mismatch is
> reported as an error.

---

## Attribute file: `attrs/<method>.json`

Each source dataset ("method") needs **one** attribute file, e.g. `attrs/SDBN1.json` or
`attrs/dEBM2.json`, whatever the resolution.

`method` in the config file usually includes the **source resolution**, e.g. `SDBN1-1000m`
for the 1 km SDBN1 product. The full name is used in output folder and file names and in the
source mask name. To find the attribute file, the pipeline first looks for
`attrs/SDBN1-1000m.json`; if it doesn't exist, it drops the resolution suffix (`-1000m`, `-4km`,
...) and uses `attrs/SDBN1.json`. So one file covers every resolution, and you only need a
resolution-specific file if a resolution really differs (e.g. different variable names).

```json
{
    "source": "SDBN1 - Brice Noel - bnoel@uliege.be",
    "epsg": {
        "AIS": 3031,
        "GrIS": 3413
    },
    "mrro": {
        "dest_units": "kg m-2 s-1",
        "src_units": "mmwe",
        "src_var": "runoffcorr",
        "src_folder": "runoff",
        "grad_file_name": "runoff_reg",
        "grad_var_name": "gradient"
    },
    "tas": {
        "dest_units": "K",
        "src_units": "K",
        "src_var": "t2mcorr",
        "src_folder": "t2m"
    }
}
```

| Key | Meaning |
|---|---|
| `source` | Written to the global `source` attribute of every output file (who produced the source data). |
| `epsg` | EPSG code of the source grid for each ice sheet: `3413`, `3031` or `4326`. |
| `<var>` | One entry per ISMIP7 variable to process (`acabf`, `mrro`, `pr`, `snowf`, `snm`, `tas`, `ts`). |
| `dest_units` | ISMIP7 units of the variable. |
| `src_units` | Units of the source variable. Must equal `dest_units`, or be `mmwe` with `dest_units` = `kg m-2 s-1` (the only conversion implemented; for gradients, `mmwe` means mm w.e. per year per metre). Any other combination stops the run with an error. |
| `src_var` | Variable name inside the source files. |
| `src_folder` | Sub-folder of `src_dir` that holds this variable's files. |
| `grad_file_name` | *(optional)* Start of the gradient file name in `Gradients/`. Needed only to process `d<var>dz`. |
| `grad_var_name` | *(optional)* Variable name inside the gradient file. |

Variable attributes for the output (`standard_name`, `long_name`, `units`) come from
`attrs/var_attributes.json`.

---

## Mask files

Two mask files are needed in `masks_dir`. Each is a NetCDF file with an integer variable
`mask` (1 = inside, 0 = outside) and dimensions `(y, x)`.

| File | Grid | Purpose |
|---|---|---|
| `<icesheet>_mask_<method>.nc`, e.g. `GrIS_mask_SDBN1-1000m.nc` | **source** grid (same shape as the source files) | Source cells outside the mask are ignored before regridding. Many products store 0 rather than NaN off the ice, so this mask is what keeps the ocean and tundra out. For GrIS it also provides the gradient files' coordinates. |
| `<icesheet>_mask_ISMIP_<target_res>.nc`, e.g. `GrIS_mask_ISMIP_1000.nc` | **ISMIP output** grid (see the table below) | Output is filled by nearest neighbour inside this mask and set to missing outside it. It should be the ice sheet **dilated by a few cells**, so ice sheet models have forcing slightly beyond today's ice margin. |

Shapes are checked, and a mask on the wrong grid stops the run with an error.

### ISMIP7 output grids

The output grids are fixed (`create_target_grid` in `regridding_fns.py`). Cell centres run
from the first to the last value in steps of `target_res`, with `x` and `y` increasing:

| Ice sheet | Projection | x range (m) | y range (m) | Size (y × x) at 1 / 2 / 4 / 8 km |
|---|---|---|---|---|
| GrIS | EPSG:3413 | −720 000 … 960 000 | −3 450 000 … −570 000 | 2881×1681 / 1441×841 / 721×421 / 361×211 |
| AIS | EPSG:3031 | −3 040 000 … 3 040 000 | −3 040 000 … 3 040 000 | 6081×6081 / 3041×3041 / 1521×1521 / 761×761 |

To build an output mask on exactly this grid:

```python
import xarray as xr
from regridding_fns import create_target_grid

grid = create_target_grid('GrIS', 1000)          # has the x and y coordinates
mask = ...                                       # your (dilated) 0/1 array, shape (y, x)
xr.Dataset({'mask': (('y', 'x'), mask.astype('int8'))},
           coords={'x': grid.x, 'y': grid.y}).to_netcdf('masks/GrIS_mask_ISMIP_1000.nc')
```

---

## Configuration

Copy `config.example.ini` to `config.ini` and edit it. Every option is commented in that file.
Relative paths are relative to the repository folder, and lists are comma-separated.

| Section | Key | Description |
|---|---|---|
| `[Regridding]` | `icesheet` | `GrIS` or `AIS` |
| | `target_res` | Output resolution in m (default: GrIS 1000, AIS 2000) |
| | `weights_dir` | Where xESMF weight files are stored and reused |
| | `masks_dir` | Folder with the two mask files |
| | `num_workers` | Parallel processes. Default: `$SLURM_CPUS_PER_TASK` in a Slurm job, otherwise 1 |
| | `regrid_scheme` | xESMF method for flux variables, normally `conservative` |
| `[Source]` | `src_dir` | Folder with the variable sub-folders (see [Input data](#input-data)) |
| | `gcm` | GCM name (used in output names) |
| | `scenario` | e.g. `historical`, `ssp585` (used in output names) |
| | `method` | Method name with source resolution, e.g. `SDBN1-1000m`. Used in output names; selects `attrs/SDBN1-1000m.json` or, if that doesn't exist, `attrs/SDBN1.json` |
| `[Output]` | `output_dir` | Base output folder |
| | `scratch_dir` | Temporary folder for decompressing `.gz` input |
| | `var_list` | ISMIP7 variables to process, e.g. `acabf, mrro, tas` (may be empty) |
| | `version` | Version number in output names |
| | `comment` | Global `comment` attribute, e.g. who prepared the data |
| `[Gradients]` | `gradients_var_list` | Variables whose gradients to process, e.g. `acabf, mrro, ts` |
| `[Cases]` | `regrid` | `yes`: regrid to the ISMIP grid. `no`: the source is already on the ISMIP grid (this is checked) and is only reformatted |
| | `climatology` | `yes`: compute the 1960–1989 climatology (historical only) |
| | `anomalies` | `yes`: compute anomalies for `acabf`, `tas`, `ts` (needs the historical climatology) |
| | `gradients` | `yes`: process the gradient files |

---

## Running

```bash
python process_to_ISMIP.py                 # uses config.ini in the repository folder
python process_to_ISMIP.py /path/to/run.ini
```

The script can be started from any folder. Each run handles **one ice sheet, one GCM, one
scenario and one method**. Use one config file per combination.

**Order matters for climatology and anomalies:** run the `historical` scenario with
`climatology = yes` first. Anomalies for any scenario are computed against that climatology.

### Slurm

`run_processing.example.slurm` is a template. Copy it to `run_processing.slurm` and edit the
partition, account, memory and environment lines. Submit it from the repository folder, so the
`log/` folder is found:

```bash
sbatch run_processing.slurm my_run.ini
```

`num_workers` defaults to `--cpus-per-task`. If you set both, keep them equal; a warning is
printed if they differ. Memory grows with the number of workers and the output resolution,
because every worker holds a full year at the output resolution.

---

## Output

### Folder layout and file names

```
<output_dir>/<icesheet>/<gcm>/<scenario>/<method>/
├── <var>/v<version>/<var>_<icesheet>_<gcm>_<scenario>_<method>_v<version>_<year>.nc
├── <var>-anomaly/v<version>/<var>-anomaly_<icesheet>_<gcm>_<scenario>_<method>_v<version>_<year>.nc
├── d<var>dz/v<version>/d<var>dz_<icesheet>_<gcm>_<scenario>_<method>_v<version>_<year>.nc
└── extra/climatology/<var>/v<version>/<var>_<icesheet>_<gcm>_historical_<method>_v<version>_1960-1989.nc
                                                                  (historical only)
```

Example: `OUTPUT/GrIS/CESM2-WACCM/historical/SDBN1-1000m/mrro/v1/mrro_GrIS_CESM2-WACCM_historical_SDBN1-1000m_v1_1850.nc`

### Variables

| Variable | Units | Description |
|---|---|---|
| `acabf` | kg m-2 s-1 | surface mass balance flux |
| `mrro` | kg m-2 s-1 | runoff |
| `pr` | kg m-2 s-1 | precipitation |
| `snowf` | kg m-2 s-1 | snowfall |
| `snm` | kg m-2 s-1 | snowmelt |
| `tas` | K | near-surface air temperature |
| `ts` | K | surface temperature, capped at 273.15 K |
| `<var>-anomaly` | as `<var>` | monthly anomaly relative to the 1960–1989 climatology (`acabf`, `tas`, `ts`) |
| `dacabfdz`, `dmrrodz` | kg m-2 s-1 m-1 | annual SMB / runoff change with surface elevation |
| `dtsdz`, `dtasdz` | K m-1 | annual temperature change with surface elevation |

### File conventions

- **Time:** standard calendar, `days since 1850-01-01`, with `time_bnds`. Monthly files have
  12 steps on the 15th of each month; gradient files have one step on 31 December. The
  climatology has a `month` dimension (1–12) instead of `time`.
- **Projection:** a `crs` grid-mapping variable (EPSG:3413 for GrIS, EPSG:3031 for AIS), with
  `grid_mapping = "crs"` on each data variable.
- **Missing values:** cells outside the output mask are `9.96921e+36` (`_FillValue`).
- **Data type:** float32, zlib-compressed.
- **Global attributes:** `source` (from the attribute file), `comment` (from the config file),
  `spatial_resolution` and `title`.

---

## What the processing does

For each variable in `var_list`:

1. **Weights.** For `regrid = yes`, xESMF weights are computed once from the first source file
   and saved as `<weights_dir>/<icesheet>_<method>_<res>_<regrid_scheme>_weights.nc`. Later runs
   reuse them.
2. **Regrid each year (in parallel):**
   - source cells outside the source mask are set to missing;
   - flux variables (`acabf`, `mrro`, `pr`, `snowf`, `snm`) use the xESMF `regrid_scheme`,
     renormalised by the fraction of valid source cells, so off-ice cells don't dilute values
     at the ice margin;
   - `tas` and `ts` are linearly interpolated in x/y;
   - missing cells inside the output mask are filled with the nearest valid value, and
     everything outside the output mask is set to missing;
   - `mmwe` per month is converted to kg m-2 s-1 using that month's length **in the source
     calendar** (a `noleap` February always has 28 days);
   - `ts` is capped at 273.15 K.
3. **Year 2300** (only `ssp126`, `ssp534-over`, `ssp585`): the mean of 2290–2299, month by month.
4. **Climatology** (historical, `climatology = yes`): the monthly mean of 1960–1989. All 30
   years must exist.
5. **Anomalies** (`anomalies = yes`; `acabf`, `tas`, `ts`): each month minus the same month of
   the climatology.

Then, for each variable in `gradients_var_list` (`gradients = yes`): each year of each gradient
file is linearly interpolated to the ISMIP grid, filled and masked as above, and converted from
`mmwe` per year to kg m-2 s-1 using the length of that year in the source calendar. The 2300
rule above applies.

> **Note on totals:** nearest-neighbour filling copies margin values into the buffer zone of
> the output mask. Sums over the whole output mask are therefore larger than the source total
> (by about 20% for Greenland runoff with a 5-cell buffer). Over the ice sheet itself, totals
> match the source.

---

## Reruns, failures and troubleshooting

- **Finished output is skipped.** A rerun only processes years whose output file is missing or
  incomplete. To regenerate, delete the files. Files are written under a temporary `.part` name
  and renamed when complete, so an interrupted job never leaves a file that looks finished.
- **Weights are reused.** If the source grid changes, delete the weights file.
- **Errors don't stop other files.** Each failed file is reported as it happens, and the
  remaining files still run. Later steps (2300, climatology, anomalies) are skipped for a
  variable that had failures. A summary is printed at the end, and the script **exits with
  status 1** if anything failed, so the Slurm job shows as failed.
- Many problems are caught before any processing starts: missing config or attribute files,
  missing masks, a variable not defined in the attribute file, or a gradient requested for a
  variable with no `grad_file_name`.

| Message | Cause / fix |
|---|---|
| `Config file not found` / `missing the [...] section` | Check the path you passed, or create `config.ini` from `config.example.ini`. |
| `Source mask not found` / `Output mask not found` | Put the mask files in `masks_dir` with the names given in [Mask files](#mask-files). |
| `... mask ... has shape ... the mask must be on the ... grid` | The mask is on the wrong grid. The source mask must match the source files; the output mask must match the ISMIP grid for `target_res`. |
| `has N time steps; expected 12 monthly values` | Source files must contain exactly one year of monthly data. |
| `Could not find year from file name` | Put the year in the file name (e.g. `name.1995.nc`). |
| `No unit conversion implemented for ...` | `src_units` must equal `dest_units` or be `mmwe` → `kg m-2 s-1`. Convert the source, or add a conversion to `regridding_fns.py`. |
| `regrid = no, but ... is not on the ISMIP x-grid` | Set `regrid = yes`, or provide data on the ISMIP grid. |
| `No gradient defined for '...'` | Remove that variable from `gradients_var_list`, or add `grad_file_name` and `grad_var_name` to the attribute file. |
| `Cannot build year 2300 ... missing output for years [...]` | Some of 2290–2299 failed or are missing; fix those first. |
| `... climatology ... not found` (anomalies) | Run the historical scenario with `climatology = yes` first. |

---

## Known limitations

- **Source grids:** EPSG:3413 and 3031 are supported. EPSG:4326 (regular lon/lat) is implemented
  for the conservative path but has not been tested; `tas`/`ts` and gradients need projected
  x/y coordinates. Curvilinear (e.g. regional climate model) grids are not supported.
- **Fixed settings in the code:** the scenarios that get a year-2300 file and the anomaly
  variables (`acabf`, `tas`, `ts`) are set at the top of `process_to_ISMIP.py`
  (`SCENARIOS_TO_2300`, `ANOMALY_VARS`). The 1960–1989 climatology period is fixed in
  `Climatology.py` and `Anomalies.py`.
- **Units:** the only conversion is `mmwe` → `kg m-2 s-1`.

---

## License

MIT, see [LICENSE](LICENSE). For questions or problems, please open an issue on GitHub.
