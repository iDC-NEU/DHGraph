#!/bin/bash -v

################################################################################
#--------------------------------- 挂载数据盘 ----------------------------------

mkdir /dataset
lsblk
# 获取500G的数据盘名称,eg. /dev/vdd
sudo mount /dev/vdd /dataset
df -h


################################################################################
#--------------------------------- 配置SSD ----------------------------------

# 获取数据盘的设备名称
sudo fdisk -lu
# 设备名称
DEVICE="/dev/vdb"

# 执行 parted 命令并自动输入交互式命令
sudo parted $DEVICE <<EOF
mklabel gpt
mkpart primary 1 100%
align-check optimal 1
print
quit
EOF

# 重启之后从这儿开始执行
partprobe
# 获取分区后新的设备名称(最后一行)
sudo fdisk -lu /dev/vdb        
sudo apt install -y e2fsprogs

# /dev/vdb1替换为新设备名
sudo mkfs -t ext4 /dev/vdb1    
sudo cp /etc/fstab /etc/fstab.bak
# 需要root身份
# /dev/vdb1替换为新设备名
echo `blkid /dev/vdb1 | awk '{print $2}' | sed 's/\"//g'` /data ext4 defaults 0 0 >> /etc/fstab  
cat /etc/fstab
# 创建需要挂载的路径，并授权
sudo mkdir /data && sudo chmod 777 /data 
sudo mount -a
df -h

################################################################################
#--------------------------------- 内存控制工具 ----------------------------------

ulimit -n
apt install cgroup-tools -y
# 输出与下面一致即可确认为: v1版本
ls /sys/fs/cgroup/memory/ 
sudo mkdir /sys/fs/cgroup/memory/test
# 看到test创建成功就行
ls /sys/fs/cgroup/memory/test 

################################################################################
#--------------------------------- 配置 BloomFilter -----------------------------

cd /home/yusong/code
git clone git@github.com:mavam/libbf.git
cd libbf
mkdir build
cd build
cmake ..
make -j8
make -j8 test
make install

################################################################################
#--------------------------------- 拉取项目代码 ----------------------------

# clone llama 
cd /home/yusong/code
git clone git@github.com:ystraw-ah/llama.git

# 其他几个系统需要pull一下

# lsmgraph
cd /home/yusong/code
git clone git@github.com:GraphStorage/LSMGraph.git
cd /home/yusong/code/LSMGraph
git pull origin master

# # livegraph
# cd /home/yusong/code/livegraph
# git pull origin master
# cd /home/yusong/code/llama
# git pull origin master

# # pull rocksdb
# cd /home/yusong/code
# rm -rf /home/yusong/code/rocksdb
# git clone git@github.com:GraphStorage/rocksdb.git
# cd /home/yusong/code/rocksdb
# git pull origin master

# # pull MBFGraph
# cd /data
# git clone git@github.com:ystraw-ah/MBFGraph.git
# cd /home/yusong/code/MBFGraph
# git pull origin master
# sudo apt-get install libaio-dev
# cd MBFGraph
# chmod 777 make.sh
# ./make.sh

mkdir ~/lsm
cd ~/lsm

# # 用于切换项目分支
# cd /home/yusong/code/LSMGraph
# git fetch
# git branch -r
# git checkout origin/fileindex
# git branch
# git checkout fileindex

echo "finish local ssd config."
