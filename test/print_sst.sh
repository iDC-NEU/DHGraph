#!/bin/bash

# Navigate to the directory
cd /data/lsmgraph_data/compaction_test/

# Loop through each file in the directory
for file in *; do
    # Check if it's a file and not a directory
    if [ -f "$file" ] && [[ $file == *.sst ]]; then
        # Execute the command with the file as an argument
        echo "$file"
        ~/code/LSMGraph/build/sstable-correctness "$file"
    fi
done
