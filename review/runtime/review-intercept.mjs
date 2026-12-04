import { spawn } from 'node:child_process';

export function isReviewReply(update, allowedId) {
  const m = update?.message;
  return Number.isSafeInteger(update?.update_id) && m?.from?.id === allowedId && m.from.is_bot === false &&
    m.chat?.type === 'private' && m.chat.id === allowedId && Number.isSafeInteger(m.reply_to_message?.message_id) &&
    !m.forward_origin && !m.forward_date && !m.via_bot && !m.edit_date &&
    typeof m.text === 'string' && m.text.trim().length > 0 && m.text.length <= 500;
}

export async function intercept(update, { allowedId, python, script, env, sendMessage, onUncertain, run = spawnChild }) {
  if (!isReviewReply(update, allowedId)) return false;
  let result;
  try {
    result = await run(python, script, env, JSON.stringify(update));
  } catch {
    onUncertain();
    return new Promise(() => {});
  }
  if (result === 'not_review_reply') return false;
  if (result === 'clarify') {
    await sendMessage(allowedId, '没有明确识别出您的决定，请说明是建单、不建单，还是暂缓；目前未执行。');
  } else if (result === 'recorded') {
    await sendMessage(allowedId, '已记录您的复核决定；实际执行结果以随后核验为准。');
  } else if (result === 'rejected') {
    await sendMessage(allowedId, '无法匹配有效复核交接，或该事项已有最终决定；请核对原消息。');
  } else {
    onUncertain();
    return new Promise(() => {});
  }
  return true;
}

export function spawnChild(python, script, env, input, timeoutMs = 90000) {
  return new Promise((resolve, reject) => {
    const child = spawn(python, [script], { env, stdio: ['pipe', 'pipe', 'ignore'], detached: true });
    let output = '';
    let timedOut = false;
    let hardStop;
    const killGroup = signal => {
      try { process.kill(-child.pid, signal); }
      catch (error) { if (error.code !== 'ESRCH') child.kill(signal); }
    };
    const timer = setTimeout(() => {
      timedOut = true;
      killGroup('SIGTERM');
      hardStop = setTimeout(() => {
        killGroup('SIGKILL');
        reject(new Error('review_bridge_timeout'));
      }, 5000);
    }, timeoutMs);
    child.stdout.setEncoding('utf8');
    child.stdout.on('data', chunk => {
      output += chunk;
      if (output.length > 1024) {
        timedOut = true;
        killGroup('SIGKILL');
      }
    });
    child.on('error', error => { clearTimeout(timer); clearTimeout(hardStop); reject(error); });
    child.on('close', code => {
      clearTimeout(timer);
      clearTimeout(hardStop);
      if (timedOut) killGroup('SIGKILL');
      if (timedOut || code !== 0) reject(new Error('review_bridge_failed'));
      else resolve(output.trim());
    });
    child.stdin.on('error', () => {});
    child.stdin.end(input);
  });
}
