import os
import glob

def count_lines_of_code(directory, file_extension):
    total_lines = 0
    for root, dirs, files in os.walk(directory):
        for file in files:
            if file.endswith(file_extension):
                file_path = os.path.join(root, file)
                print(file_path)
                try:
                    with open(file_path, 'r', encoding='utf-8') as f:
                        for line in f:
                            if line.strip():
                                total_lines += 1
                except UnicodeDecodeError:
                    try:
                        with open(file_path, 'r', encoding='latin1') as f:  # 尝试不同的编码
                            for line in f:
                                if line.strip():
                                    total_lines += 1
                    except UnicodeDecodeError:
                        print(f"无法解码文件: {file_path}")
    return total_lines

# 使用示例
directory_path = '../src/'  # 替换为你的文件夹路径
# file_extension = '.py'  # 替换为你想要统计的文件类型
file_extension = ''
lines = count_lines_of_code(directory_path, file_extension)
print(f'总代码行数: {lines}')
