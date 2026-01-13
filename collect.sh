#!/bin/bash
set -e
output_csv="resid2.csv"
echo "run_id,avg_system_time_sec" > "$output_csv"

# Process each output file
for file in runs/slurm-*.out; do
    # Extract job ID from filename (e.g., "runs/slurm-12345.out" -> "12345")
    job_id=$(basename "$file" | sed -E 's/slurm-([0-9]+)\.out/\1/')
    
    # Extract Avg System Time (last occurrence in file)
    avg_time=$(grep "Avg System Time:" "$file" | tail -1 | awk '{print $4}' | sed 's/s$//')
    
    # Handle missing data cases
    if [[ -z "$avg_time" ]]; then
        echo "Warning: No Avg System Time found in $file"
        avg_time="NaN"
    fi
    
    echo "$job_id,$avg_time" >> "$output_csv"
done

echo "Results aggregated to $output_csv"
echo "Total runs processed: $(($(wc -l < "$output_csv") - 1))"
