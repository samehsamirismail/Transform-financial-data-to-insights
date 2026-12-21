from dataclasses import replace

from finpipe.bronze import write_bronze
from finpipe.quality import validate_batch
from finpipe.silver import build_silver


def raw_to_silver(spark, settings, batch_id):
    lenient = replace(settings, dq_max_error_rate=1.0)
    _, annotated = validate_batch(spark, lenient, batch_id)
    write_bronze(lenient, batch_id, annotated)
    return build_silver(spark, lenient)
