#!/bin/bash
set -e
mkdir -p runs_speedup
declare -a job_ids
declare -a process_counts

# Submit jobs for n=3 to n=50
for n in {3..30}; do
    output_file="runs_speedup/slurm-%j_n${n}.out"
    
    # Submit job with specific process count
    job_info=$(sbatch -n $n -o "$output_file" src/job.sh)
    job_id=$(echo "$job_info" | awk '{print $4}')
    
    # Store tracking info
    job_ids+=("$job_id")
    process_counts+=("$n")
    
    echo "[$n/50] Submitted job $job_id with $n processes"
    sleep 0.2
done

echo -e "\nSubmitted all 48 jobs. Waiting for completion..."

# Wait for all jobs to finish
for idx in "${!job_ids[@]}"; do
    job_id=${job_ids[$idx]}
    n=${process_counts[$idx]}
    
    while squeue -j "$job_id" &>/dev/null; do
        sleep 5
    done
    echo "✓ Completed job $job_id ($n processes)"
done

echo -e "\nAll speedup test jobs finished!"
echo "Results saved in runs_speedup/"
