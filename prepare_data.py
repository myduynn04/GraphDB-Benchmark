# graph-benchmark/prepare_data.py
import pandas as pd
import os

INPUT_DIR = 'data_original'
OUTPUT_DIR = 'data_processed'
os.makedirs(OUTPUT_DIR, exist_ok=True)

print("--- Cleaning CSV headers for online loading ---")

# Xử lý Nodes
nodes_df = pd.read_csv(os.path.join(INPUT_DIR, 'nodes.csv'))
nodes_df.rename(columns={'id:ID': 'productId'}, inplace=True)
nodes_df.to_csv(os.path.join(OUTPUT_DIR, 'nodes_clean.csv'), index=False)
print("  - Created nodes_clean.csv")

# Xử lý Edges
edges_df = pd.read_csv(os.path.join(INPUT_DIR, 'edges.csv'))
edges_df.rename(columns={
    ':START_ID': 'startNodeId',
    ':END_ID': 'endNodeId',
    ':TYPE': 'relationshipType'
}, inplace=True)
edges_df.to_csv(os.path.join(OUTPUT_DIR, 'edges_clean.csv'), index=False)
print("  - Created edges_clean.csv")

print("--- Data preparation complete ---")