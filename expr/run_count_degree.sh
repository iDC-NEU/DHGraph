for dataname in it-2004 twitter-2010 friendster uk-2007
do
  echo $dataname
  g++ -std=c++17 -pthread /home/yusong/code/LSMGraph/expr/count_degree.cc -o count_degree 
  ./count_degree /data_old/dataset/${dataname}/${dataname}.e.b.random.b
  echo "--------------------------------------------------"
done