#!/bin/bash
# Example Slurm job for process_to_ISMIP.py
# Copy to run_processing.slurm, edit the marked lines for your cluster, then:
#     sbatch run_processing.slurm [path/to/config.ini]
#
# Submit from the repository folder: the log/ folder below is relative to where you submit.
# If num_workers is not set in the config file, it defaults to --cpus-per-task.

#SBATCH --job-name=ismip7_atmo
#SBATCH --output=log/ismip7_atmo_%j.log   # log/ must exist (it is included in the repository)
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=12                # number of parallel workers
#SBATCH --mem=128G                        # memory grows with the number of workers and the resolution
#SBATCH --time=04:00:00
##SBATCH --partition=<partition>          # EDIT for your cluster (remove one '#' to enable)
##SBATCH --account=<account>              # EDIT for your cluster

CONFIG=${1:-config.ini}
REPO_DIR=${SLURM_SUBMIT_DIR:-$(pwd)}   # the folder sbatch was run from

echo "Starting job on $(hostname) at $(date) with config ${CONFIG}"

# --- Option A: conda environment (see environment.yml) --------------------
# EDIT: however conda is set up on your cluster, e.g. `module load miniforge`
source "$(conda info --base)/etc/profile.d/conda.sh"
conda activate ismip7-atmo
python -u "${REPO_DIR}/process_to_ISMIP.py" "${CONFIG}"
STATUS=$?

# --- Option B: Apptainer container ---------------------------------------
# Comment out Option A and use this instead. EDIT the container path and the
# folders to bind (every input/output folder must be bound).
# CONTAINER=/path/to/container.sif
# export APPTAINERENV_ESMFMKFILE="/opt/conda/lib/esmf.mk"
# apptainer exec --bind /path/to/data/,/path/to/output/ "${CONTAINER}" \
#     python -u "${REPO_DIR}/process_to_ISMIP.py" "${CONFIG}"
# STATUS=$?

echo "Job finished at $(date) with exit status ${STATUS}"
exit ${STATUS}
