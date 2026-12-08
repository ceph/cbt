"""
Type definitions for the workloads classes
"""

from typing import Union

# A value as pyyaml parsed it, before the workloads layer stringifies it.
# Nested mappings are not supported as workload options, so they are
# deliberately absent here.
YamlScalar = Union[str, int, float, bool, None]
YamlOptionValue = Union[YamlScalar, list[YamlScalar]]

WorkloadType = dict[str, Union[str, list[str]]]
WorkloadYamlType = dict[str, dict[str, YamlOptionValue]]

# A benchmark's yaml section: flat options, plus the nested 'workloads' key.
BenchmarkConfigurationType = dict[str, Union[WorkloadYamlType, YamlOptionValue]]
