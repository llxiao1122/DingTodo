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

function spawnChild(python, script, env, input) {
  return new Promise((resolve, reject) => {
    const child = spawn(python, [script], { env, stdio: ['pipe', 'pipe', 'ignore'] });
    let output = '';
    child.stdout.setEncoding('utf8');
    child.stdout.on('data', chunk => { output += chunk; if (output.length > 1024) child.kill(); });
    child.on('error', reject);
    child.on('close', code => code === 0 ? resolve(output.trim()) : reject(new Error('review_bridge_failed')));
    child.stdin.on('error', () => {});
    child.stdin.end(input);
  });
}
