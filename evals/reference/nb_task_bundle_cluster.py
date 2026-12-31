from blockx import DirectCallConfig, NormalTableWriteHandler, TaskBuilder

ids = [f'pool-{i}' for i in range(3000)]
config = DirectCallConfig(func_id='chaintabledev.zc_eval_refresh_row', args_list=[[i] for i in ids])
result = TaskBuilder.build(config, NormalTableWriteHandler('chaintabledev.zc_eval_summary')).submit(cluster='bundle')
if not result.task_result.success:
    raise RuntimeError(result.error)
