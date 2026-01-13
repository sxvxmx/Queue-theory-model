#!/bin/bash
set -e
mkdir -p runs
job_ids=()

# Submit 100 jobs
for i in {1..100}; do
    output=$(sbatch -N 2 -n 5 -o "runs/slurm-%j.out" --distribution=cyclic src/job.sh)
    job_id=$(echo "$output" | awk '{print $4}')
    job_ids+=("$job_id")
    echo "[$i] Submitted job $job_id"
    sleep 0.2
done

echo -e "\nWaiting for all jobs to complete..."
for job_id in "${job_ids[@]}"; do
    while squeue -j "$job_id" &>/dev/null; do
        sleep 2
    done
    echo "Job $job_id completed"
done

echo -e "\nAll 100 jobs finished!"
