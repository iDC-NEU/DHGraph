mem_path=/sys/fs/cgroup/memory/test
set_limit_memory() {
    local limit_mem=$1
    echo "@usable_mem: ${limit_mem}"
    local dataset_name=$2
    cd ${mem_path}
    # limit_mem=500M
    d_size=${datasize[${dataset_name}]} 
    if [[ -z "$d_size" ]]; then
        echo "erro: no '$dataset_name' size"
        exit 1
    fi
    set_size=`expr ${datasize[${dataset_name}]} + $limit_mem`G
    echo $dataset_name, ${d_size}+${limit_mem}=${set_size}
    echo "@limit_mem: ${set_size}"
    sudo sh -c "echo ${set_size} > memory.limit_in_bytes"
    eval "cat memory.limit_in_bytes"
}