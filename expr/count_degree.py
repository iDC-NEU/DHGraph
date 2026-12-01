import re
import matplotlib.pyplot as plt
import argparse

def count_numbers_in_intervals(text):
    # intervals = [(0, 0), (1, 1), (2, 2), (3, 4), (5, 8), (9, 16), (17, 32), (33, 64), (65, 128), (129, 256), (257, 512), (513, 1024), (1025, 1e10)]
    intervals = [(0, 2), (3, 4), (5, 8), (9, 16), (17, 32), (33, 64), (65, 128), (129, 256), (257, 512), (513, 1024), (1025, 1e10)]
    counts = {(start, end): 0 for start, end in intervals}

    # for num in re.findall(r'\d+', text):
    nums_list = text.strip("").strip("\n").split(" ")
    for num in nums_list:
        if len(num) <= 0:
          continue
        num = int(num)
        for start, end in intervals:
            if start <= num <= end:
                counts[(start, end)] += 1
                break

    return counts

def plot_counts(counts):
    print(counts)
    labels = [f"{k[0]}-{k[1]}" for k in counts.keys()]
    values = list(counts.values())

    # Plotting
    plt.figure(figsize=(10, 8))
    plt.bar(labels, values, color='skyblue')
    plt.xlabel('Range')
    plt.ylabel('Counts')
    plt.title('Histogram of Counts by Range')
    plt.xticks(rotation=45, ha="right")
    plt.tight_layout()

    plt.savefig("my_histogram.png", dpi=300)
    # plt.show()

# 运行命令：
#   python3 /home/yusong/code/LSMGraph/expr/count_degree.py degree_2.degree

parser = argparse.ArgumentParser(description='Count numbers in intervals.')
parser.add_argument('file_name', type=str, help='The text file to count numbers in intervals.')
args = parser.parse_args()

with open(args.file_name, "r") as f:
    text = f.read()
counts = count_numbers_in_intervals(text)
for key, value in counts.items():
    print(f"{key}:\t {value}")


# 统计比例：
values = counts.values()
# Calculating the total sum of values
total_sum = sum(values)
# Calculating the proportion of each value to the total sum
proportions = [value / total_sum for value in values]
print(proportions)

for p in proportions:
    print(p, '\t')

plot_counts(counts)