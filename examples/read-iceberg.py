import json
import os
import sys

from pyiceberg.catalog import load_catalog


def main():
    count = int(sys.argv[1])
    catalog = load_catalog(
        'tableflow_demo',
        type='rest',
        uri=os.environ['TABLEFLOW_DEMO_CATALOG_URL'],
        token=os.environ['TABLEFLOW_DEMO_CATALOG_TOKEN'],
    )
    table = catalog.load_table('analytics.orders')
    data = table.scan().to_arrow()
    ids = set()
    offsets = set()
    total = 0
    for batch in data.to_batches(max_chunksize=8192):
        for row in batch.to_pylist():
            order_id = row['id']
            partition = row['cflt_metadata_partition']
            offset = row['cflt_metadata_offset']
            assert 0 <= order_id < count, f'Unexpected order {order_id}'
            assert partition == order_id % 3, f'Unexpected partition for {order_id}'
            assert offset == order_id // 3, f'Unexpected offset for {order_id}'
            assert row['amount'] == order_id % 10000 + 100, f'Unexpected amount for {order_id}'
            assert order_id not in ids, f'Duplicate order {order_id}'
            assert (partition, offset) not in offsets, f'Duplicate offset {partition}:{offset}'
            ids.add(order_id)
            offsets.add((partition, offset))
            total += row['amount']
    assert len(ids) == count, f'Expected {count} orders, got {len(ids)}'
    assert total == sum(i % 10000 + 100 for i in range(count))
    print(json.dumps({'rows': len(ids), 'uniqueOffsets': len(offsets), 'amountSum': str(total)}))


if __name__ == '__main__':
    main()
