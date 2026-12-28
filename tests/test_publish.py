import boto3
from jobutil import KEEP_RUNS, Publisher
from moto import mock_aws


def test_go_live_points_to_the_new_run_and_removes_old_ones():
    with mock_aws():
        s3, glue = boto3.client("s3"), boto3.client("glue")
        s3.create_bucket(Bucket="lake")
        glue.create_database(DatabaseInput={"Name": "gold"})
        runs = [f"run_2026122{day}T120000Z" for day in range(1, 6)]
        for run in runs:
            s3.put_object(Bucket="lake", Key=f"gold/fact_lead/{run}/part-0.parquet", Body=b"x")

        for run in runs[-2:]:  # first creates the table, then updates it
            publisher = Publisher(None, "s3://lake/gold", "gold", glue, s3)
            publisher.saved = {"fact_lead": (f"s3://lake/gold/fact_lead/{run}", [("lead_id", "string")])}
            publisher.go_live()

        table = glue.get_table(DatabaseName="gold", Name="fact_lead")["Table"]
        assert table["StorageDescriptor"]["Location"] == f"s3://lake/gold/fact_lead/{runs[-1]}/"
        left = {item["Key"].split("/")[2] for item in s3.list_objects_v2(Bucket="lake")["Contents"]}
        assert left == set(runs[-KEEP_RUNS:])
