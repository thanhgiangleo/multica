-- name: UpdateTaskModelRoute :execrows
UPDATE agent_task_queue SET zbs_model_route = $2
WHERE id = $1;
