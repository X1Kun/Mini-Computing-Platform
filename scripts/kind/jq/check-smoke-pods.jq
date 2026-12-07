def pod_owned_by($uid):
  first(.items[] | select(any(.metadata.ownerReferences[]?;
    .kind == "Job" and .controller == true and .uid == $uid))) // {};

def running_on($node):
  .spec.nodeName == $node
  and .metadata.deletionTimestamp == null
  and any(.status.containerStatuses[]?; .name == "worker" and .state.running != null);

def both_running:
  (.a | running_on($node_a)) and (.b | running_on($node_b));

{
  a: pod_owned_by($job_a),
  b: pod_owned_by($job_b),
  waiting: pod_owned_by($job_waiting)
}
| if $check == "a-running" then
    .a | running_on($node_a)
  elif $check == "both-running" then
    both_running
  elif $check == "waiting" then
    select(both_running)
    | .waiting
    | select((.spec.nodeName // "") == ""
        and any(.status.conditions[]?;
          .type == "PodScheduled" and .status == "False" and .reason == "Unschedulable"))
    | .metadata.uid
  elif $check == "rescheduled" then
    (.waiting | .metadata.uid == $pod_uid and running_on($node_a)) and (.b | running_on($node_b))
  else
    error("Unknown smoke test check: \($check)")
  end
