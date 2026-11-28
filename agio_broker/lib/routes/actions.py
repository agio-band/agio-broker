import json
import logging

from agio.core import actions
from agio.core.entities.project import AProject
from agio.core.events import subscribe_manager
from agio.core.workspaces import AWorkspaceManager
from agio.tools import args_helper, env_names, launching
from agio_broker.lib.router import router

logger = logging.getLogger(__name__)

@router.add('action')
def execute_action(request: dict, request_id: str) -> dict | None:
    action_data = request['data']
    logger.debug('Action requested: %s', action_data)
    keep_console = bool(action_data.get('keep_console'))
    ws_id = get_workspace_id(action_data)
    if ws_id:
        # execute action as command with different workspace using project id
        workspace_manager = AWorkspaceManager.create_from_id(ws_id)
        logger.info(f'Executing action with workspace "{ws_id}"')
        kwargs = action_data.get('kwargs') or {}
        # forward console mode to the action: it must chain into this console, not open a new one
        kwargs['keep_console'] = keep_console
        args = args_helper.dict_to_args(kwargs)
        # positional args must go BEFORE the option flags: the arg parser
        # treats any non-dash token after a flag as its value,
        # so "--keep-console C:\script.py" would eat the path as the flag value
        action_args = [str(a) for a in (action_data.get('args') or [])]
        cmd = [
            'action', action_data['action'],
            *action_args,
            *args
        ]
        logger.info(f'Launch cmd (console={keep_console}): agio {" ".join(cmd)}')
        logger.info(f'WS ID: {workspace_manager.launching_id}')
        envs = {'AGIO_ACTION_REQUEST_ID': request_id}
        if keep_console:
            # the console exists to show the launch process:
            # let the whole launch chain log at debug level,
            # so the intermediate launch logs are visible there
            envs[env_names.LOG_LEVEL] = 'DEBUG'
        with subscribe_manager(
                'core.workspace.before_install',
                lambda payload: actions.execute_action(
                    'desk.show_message',
                    text="Workspace creation is started. Please wait...")):
            try:
                result = launching.exec_agio_command(
                    cmd,
                    envs=envs,
                    workspace=workspace_manager,
                    use_custom_pipe=not keep_console,
                    new_console=keep_console,
                    keep_console=keep_console,
                    # don't block the http response on the console lifetime
                    detached=keep_console,
                )
            except RuntimeError as error:
                # the child failed: show the pipe data it managed to send
                # (the error json), then fail the http response with the same details
                pipe_data = getattr(error, 'pipe_data', None)
                pipe_text = pipe_data.decode() if isinstance(pipe_data, bytes) else (pipe_data or '')
                if pipe_text:
                    print(f'ACTION ERROR:\n{pipe_text}', flush=True)
                    raise Exception(f'Action failed: {pipe_text}') from error
                raise
        if keep_console:
            # the command runs in its own detached console, no result to fetch
            return {'pid': result.pid} if hasattr(result, 'pid') else None
        # debug output of the pipe result to the desk console:
        # the pipe carries only json, the child logs go to the console as usual
        result_text = result.decode() if isinstance(result, bytes) else result
        # print(f'ACTION RESULT:\n{result_text}', flush=True)
        try:
            return json.loads(result)
        except (json.decoder.JSONDecodeError, TypeError):
            return result
    else:
        action_name_full = action_data.get('action')
        logger.debug('Executing action %s', action_name_full)
        if not action_name_full:
            raise Exception('Action name not set')
        action_func = actions.get_action_func(action_name_full)
        args = action_data.get('args') or []
        kwargs = action_data.get('kwargs') or {}
        resp = action_func(*args, **kwargs)
        return resp


def get_workspace_id(action_data: dict) -> str | None:
    ws_id = action_data.get('workspace_id')
    if ws_id:
        return ws_id
    project_id = action_data.get('project_id')
    if project_id:
        project = AProject(project_id)
        ws_id = project.workspace_launching_id
        if not ws_id:
            raise ValueError(f'Workspace not configured for project {project.name}')
        return ws_id
    return None

