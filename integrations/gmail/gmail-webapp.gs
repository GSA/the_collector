/**
 * Read-only Gmail web app for The Collector (GSA/the_collector).
 * Runs as the deploying user and is callable only by that user ("Only myself").
 * Uses the Gmail advanced service with scope `gmail.readonly`: it cannot send,
 * modify, relabel, or delete messages.
 *
 * Deployment steps (https://script.google.com):
 *  1. Project Settings -> check "Show appsscript.json manifest file in editor".
 *  2. Replace Code.gs with this file and appsscript.json with integrations/gmail/appsscript.json.
 *  3. Optional: run `removeTriggers` once to clear any legacy scheduled triggers.
 *  4. Deploy -> New deployment -> Web app:
 *       Execute as: Me
 *       Who has access: Only myself
 *  5. Configure The Collector:
 *       collector email setup <https://script.google.com/macros/s/.../exec> --rclone-remote <remote>
 *
 * Read-only endpoints:
 *   GET ?action=whoami
 *       ?action=search&q=<gmail query>&max=<n>&page=<token>
 *       ?action=history&startHistoryId=<id>&max=<n>&page=<token>
 *       ?action=get&id=<messageId>
 *       ?action=thread&id=<threadId>
 *       ?action=attachment&id=<messageId>&att=<attachmentId>
 */
function doGet(e) {
  const p = (e && e.parameter) ? e.parameter : {};
  let out;
  try {
    if (p.action === 'search') {
      out = search_(p.q || '', Math.min(Number(p.max) || 25, 100), p.page);
    } else if (p.action === 'history') {
      out = history_(p.startHistoryId, Math.min(Number(p.max) || 100, 500), p.page);
    } else if (p.action === 'get') {
      out = message_(p.id);
    } else if (p.action === 'thread') {
      out = (Gmail.Users.Threads.get('me', p.id, { format: 'full' }).messages || []).map(parse_);
    } else if (p.action === 'attachment') {
      const att = Gmail.Users.Messages.Attachments.get('me', p.id, p.att);
      out = { data: Utilities.base64Encode(bytes_(att.data)) };
    } else if (p.action === 'whoami') {
      out = Gmail.Users.getProfile('me');
    } else {
      out = { error: 'unknown action' };
    }
  } catch (err) {
    out = { error: String(err) };
  }
  return ContentService.createTextOutput(JSON.stringify(out)).setMimeType(ContentService.MimeType.JSON);
}

function history_(startHistoryId, max, page) {
  const opts = { startHistoryId: String(startHistoryId || ''), maxResults: max, historyTypes: ['messageAdded'] };
  if (page) opts.pageToken = page;
  const res = Gmail.Users.History.list('me', opts);
  const ids = [];
  const seen = {};
  (res.history || []).forEach(entry => {
    (entry.messagesAdded || []).forEach(added => {
      const mid = added && added.message && added.message.id;
      if (mid && !seen[mid]) {
        seen[mid] = true;
        ids.push(mid);
      }
    });
  });
  return { messageIds: ids, historyId: res.historyId || null, next: res.nextPageToken || null };
}

function removeTriggers() {
  ScriptApp.getProjectTriggers().forEach(t => ScriptApp.deleteTrigger(t));
}

function search_(q, max, page) {
  const opts = { q: q, maxResults: max };
  if (page) opts.pageToken = page;
  const res = Gmail.Users.Messages.list('me', opts);
  const messages = (res.messages || []).map(r => {
    const m = Gmail.Users.Messages.get('me', r.id, {
      format: 'metadata',
      metadataHeaders: ['From', 'To', 'Subject', 'Date']
    });
    const h = headers_(m);
    return {
      id: m.id,
      thread: m.threadId,
      internalDate: m.internalDate || null,
      labels: m.labelIds || [],
      date: h.date || '',
      from: h.from || '',
      to: h.to || '',
      subject: h.subject || '',
      snippet: m.snippet || ''
    };
  });
  return { messages: messages, next: res.nextPageToken || null, estimate: res.resultSizeEstimate || 0 };
}

function message_(id) {
  return parse_(Gmail.Users.Messages.get('me', id, { format: 'full' }));
}

function headers_(m) {
  const h = {};
  ((m.payload && m.payload.headers) || []).forEach(x => {
    h[String(x.name || '').toLowerCase()] = x.value;
  });
  return h;
}

function bytes_(data) {
  return typeof data === 'string' ? Utilities.base64DecodeWebSafe(data) : data;
}

function decode_(data) {
  return Utilities.newBlob(bytes_(data)).getDataAsString('UTF-8');
}

function parse_(m) {
  const h = headers_(m);
  let plain = '';
  let html = '';
  const attachments = [];
  const walk = part => {
    if (!part) return;
    if (part.filename && part.body && part.body.attachmentId) {
      attachments.push({
        name: part.filename,
        mime: part.mimeType || 'application/octet-stream',
        size: part.body.size || 0,
        att: part.body.attachmentId
      });
    } else if (part.mimeType === 'text/plain' && part.body && part.body.data && !plain) {
      plain = decode_(part.body.data);
    } else if (part.mimeType === 'text/html' && part.body && part.body.data && !html) {
      html = decode_(part.body.data);
    }
    (part.parts || []).forEach(walk);
  };
  walk(m.payload);
  return {
    id: m.id,
    thread: m.threadId,
    internalDate: m.internalDate || null,
    labels: m.labelIds || [],
    date: h.date || '',
    from: h.from || '',
    to: h.to || '',
    cc: h.cc || '',
    subject: h.subject || '',
    body: plain,
    html: plain ? '' : html,
    attachments: attachments
  };
}
