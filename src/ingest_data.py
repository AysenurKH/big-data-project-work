import subprocess  #lets python execute terminal cmds 
from pathlib import Path
import argparse

parser = argparse.ArgumentParser() 
parser.add_argument("--dataset", required=True) #terminal input

args = parser.parse_args()  #reads the input from the terminal
dataset = Path(args.dataset)    #has the value, converts input from string to path

#validating dataset
if not dataset.is_dir():
    print("Dataset folder doenst exist")
    exit(1) #stops programm and shows error

print("Dataset folder found")

#creating destination directory if doesnt exist already
subprocess.run([
    "docker", "compose", "exec", "-T", "namenode",
    "hdfs", "dfs", "-mkdir", "-p", "/raw"
], check=True)

for folder in dataset.glob("Bidslab*"):
    hdfs_path = f"/raw/{folder.name}"

    result = subprocess.run([
        "docker", "compose", "exec", "-T", "namenode", "hdfs", "dfs", "-test", "-e", hdfs_path  #checking if a path exist
    ])

    if result.returncode == 0:  #tell if command succeded
        continue


    else:
        print(f"uploading {folder.name}")

        subprocess.run([
                    "docker", "compose", "cp",
                    str(folder), f"namenode:/tmp/{folder.name}"
                ], check=True)

        subprocess.run([  # uploads participant to HDFS
            "docker", "compose", "exec", "-T", "namenode",
            "hdfs", "dfs", "-put", f"/tmp/{folder.name}", "/raw/"
        ], check=True)

        subprocess.run([  # removes temporary copy
            "docker", "compose", "exec", "-T", "namenode",
            "rm", "-rf", f"/tmp/{folder.name}"
        ], check=True)

for filename in ["README.md", "LICENSE.txt", "SHA256SUMS.txt"]:
    file = dataset / filename
    result = subprocess.run([
        "docker", "compose", "exec", "-T", "namenode",
        "hdfs", "dfs", "-test", "-e", f"/raw/{filename}"
    ])

    if result.returncode == 0:
        continue

    subprocess.run([
        "docker", "compose", "cp",
        str(file), f"namenode:/tmp/{filename}"
    ], check=True)

    subprocess.run([
        "docker", "compose", "exec", "-T", "namenode",
        "hdfs", "dfs", "-put", f"/tmp/{filename}", "/raw/"
    ], check=True)

    subprocess.run([
        "docker", "compose", "exec", "-T", "namenode",
        "rm", f"/tmp/{filename}"
    ], check=True)

print("ingestion finished :D")

subprocess.run([
    "docker", "compose", "exec", "-T", "namenode",
    "hdfs", "dfs", "-count", "/raw"
], check=True)


# to run this paste on terminal:
# python src/ingest_data.py --dataset /path_to_dataset