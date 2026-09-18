from .ray_job_sensor import ray_job_status_sensor
from .cleaning_sensor import cleaning_sensor


CPU_SENSORS = [cleaning_sensor]
NPU_SENSORS = [ray_job_status_sensor]
ALL_SENSORS = [*CPU_SENSORS, *NPU_SENSORS]
