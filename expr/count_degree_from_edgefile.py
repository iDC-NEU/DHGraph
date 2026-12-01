from collections import defaultdict
import re
import matplotlib.pyplot as plt
import argparse

path="/data_old/dataset/UserBehavior.csv"
# with open(path, 'r') as file:
#     lines = file.readlines()

# degree = {}
# for line in lines:
#     columns = line.strip().split(',')
#     degree[columns[0]] += 1

counts = defaultdict(int)

with open(path, 'r') as file:
    lines = file.readlines()

for line in lines:
    columns = line.strip().split(',')
    first_column = columns[1]
    counts[first_column] += 1

# with open('new_file.txt', 'w') as new_file:
#     new_file.writelines(new_lines)

def count_numbers_in_intervals(nums_list):
    intervals = [(0, 0), (1, 1), (2, 2), (3, 4), (5, 8), (6, 16), (17, 32), (33, 64), (65, 128), (129, 256), (257, 512), (513, 1024), (1025, 1e10)]
    counts = {(start, end): 0 for start, end in intervals}

    # for num in re.findall(r'\d+', text):
    # nums_list = text.strip("").strip("\n").split(" ")
    for num in nums_list:
        # if len(num) <= 0:
        #   continue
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

    plt.savefig("degree.png", dpi=300)
    # plt.show()

nums_list = []
for number, count in counts.items():
    nums_list.append(count)

print(nums_list)

counts = count_numbers_in_intervals(nums_list)
for key, value in counts.items():
    print(f"{key}:\t {value}")

# 统计比例：
values = counts.values()
# Calculating the total sum of values
total_sum = sum(values)
# Calculating the proportion of each value to the total sum
proportions = [value / total_sum for value in values]
print(proportions)

plot_counts(counts)