def control_plane:
  .metadata.labels | has("node-role.kubernetes.io/control-plane");

.items as $nodes
| [$nodes[] | select(control_plane)] as $control
| [$nodes[] | select((control_plane | not) and .metadata.labels[$node_label] == "a")] as $a
| [$nodes[] | select((control_plane | not) and .metadata.labels[$node_label] == "b")] as $b
| select(
    ($nodes | length) == 3
    and ($control | length) == 1
    and ($control[0].metadata.labels | has($node_label) | not)
    and ($a | length) == 1
    and ($b | length) == 1
  )
| [$a[0].metadata.name, $b[0].metadata.name] | @tsv
