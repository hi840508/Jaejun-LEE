// build: 2026-07-31 항목5 미러 라우트 반영 재시작 트리거
const express = require('express');
const cors = require('cors');
const sqlite3 = require('sqlite3').verbose();
const path = require('path');
const http = require('http');
const crypto = require('crypto');
const zlib = require('zlib');
const fs = require('fs');
const { Server } = require('socket.io');

const app = express();
app.use(cors({ origin: "*" }));
app.use(express.json({ limit: '1000mb' }));
app.use(express.urlencoded({ extended: true, limit: '1000mb' }));

// ===================== 💬 채팅 첨부 로컬 디스크 저장 =====================
// 예전: 첨부(이미지·영상·3D)를 base64로 메시지 텍스트에 통째 인라인 → 방 열 때마다 전량 재전송(느림).
// 이제: 파일을 서버 로컬 디스크(chat_uploads/)에 1회 저장하고 메시지엔 URL만 담는다 → 로딩 시 썸네일/URL만, 원본은 클릭 시 지연 로드 + 브라우저 캐시.
const CHAT_UPLOAD_DIR = path.join(__dirname, 'chat_uploads');
try { fs.mkdirSync(CHAT_UPLOAD_DIR, { recursive: true }); } catch (e) { console.warn('chat_uploads 생성 실패', e && e.message); }
// 🔒 가입·심사 서류(사업자등록증·자격증) — 채팅 첨부와 달리 14일 자동삭제·공개 주소 대상이 아니다. 본인·관리자만 /api/merchant/doc 으로 연다.
const PRIVATE_DOC_DIR = path.join(__dirname, 'private_docs');
try {
    fs.mkdirSync(PRIVATE_DOC_DIR, { recursive: true, mode: 0o700 });
    for (const f of fs.readdirSync(CHAT_UPLOAD_DIR)) if (/^regdoc_/.test(f)) { fs.renameSync(path.join(CHAT_UPLOAD_DIR, f), path.join(PRIVATE_DOC_DIR, f)); console.log('🔒 가입 서류를 비공개 폴더로 옮김'); }
} catch (e) { console.warn('가입 서류 옮기기 실패:', e && e.message); }
app.use('/chat-files', express.static(CHAT_UPLOAD_DIR, { maxAge: '365d', immutable: true }));

// ☁️ Cloudflare R2 첨부 오프로드 — r2.config.json(비공개, git 제외) 또는 환경변수 있으면 R2에 저장(무료 egress). 없으면 로컬 디스크.
let _r2 = null;
(function _initR2() {
    try {
        let cfg = null;
        const p = path.join(__dirname, 'r2.config.json');
        if (fs.existsSync(p)) cfg = JSON.parse(fs.readFileSync(p, 'utf8'));
        else if (process.env.R2_ACCESS_KEY_ID) cfg = { accountId: process.env.R2_ACCOUNT_ID, endpoint: process.env.R2_ENDPOINT, accessKeyId: process.env.R2_ACCESS_KEY_ID, secretAccessKey: process.env.R2_SECRET_ACCESS_KEY, bucket: process.env.R2_BUCKET, publicBase: process.env.R2_PUBLIC_BASE };
        if (!cfg || !cfg.accessKeyId || !cfg.bucket || !cfg.publicBase) return;
        const { S3Client } = require('@aws-sdk/client-s3');
        const client = new S3Client({ region: 'auto', endpoint: cfg.endpoint || ('https://' + cfg.accountId + '.r2.cloudflarestorage.com'), credentials: { accessKeyId: cfg.accessKeyId, secretAccessKey: cfg.secretAccessKey } });
        _r2 = { client, bucket: cfg.bucket, publicBase: String(cfg.publicBase).replace(/\/+$/, '') };
        console.log('☁️ R2 첨부 오프로드 활성화:', _r2.publicBase, '(bucket:', _r2.bucket + ')');
    } catch (e) { console.warn('R2 초기화 실패 → 로컬 디스크 사용:', e && e.message); _r2 = null; }
})();
function _mimeFromExt(ext) {
    const m = { '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.png': 'image/png', '.gif': 'image/gif', '.webp': 'image/webp', '.svg': 'image/svg+xml', '.bmp': 'image/bmp', '.pdf': 'application/pdf', '.mp4': 'video/mp4', '.webm': 'video/webm', '.mov': 'video/quicktime', '.mp3': 'audio/mpeg', '.wav': 'audio/wav', '.m4a': 'audio/mp4', '.txt': 'text/plain', '.md': 'text/plain', '.html': 'text/html', '.json': 'application/json', '.csv': 'text/csv', '.zip': 'application/zip' };
    return m[String(ext || '').toLowerCase()] || 'application/octet-stream';
}
// 💬 첨부 보존기간 최대 14일 — 초과분 자동 삭제(디스크 무한 누적 방지). 부팅 시 1회 + 6시간마다.
const CHAT_ATTACH_TTL_MS = 14 * 24 * 60 * 60 * 1000;
function cleanupOldChatAttachments() {
    try {
        const now = Date.now();
        let removed = 0, freed = 0;
        for (const f of fs.readdirSync(CHAT_UPLOAD_DIR)) {
            const fp = path.join(CHAT_UPLOAD_DIR, f);
            try {
                const st = fs.statSync(fp);
                if (/^regdoc_/.test(f)) continue;   // 옮기지 못한 가입 서류는 지우지 않는다
                if (st.isFile() && (now - st.mtimeMs) > CHAT_ATTACH_TTL_MS) { freed += st.size; fs.rmSync(fp, { force: true }); removed++; }
            } catch (_) {}
        }
        if (removed) console.log(`🧹 채팅 첨부 정리: ${removed}개 삭제(${(freed / 1048576).toFixed(1)}MB) — 14일 초과`);
    } catch (e) { console.warn('첨부 정리 오류', e && e.message); }
}
cleanupOldChatAttachments();
setInterval(cleanupOldChatAttachments, 6 * 60 * 60 * 1000);
// ☁️🧹 R2에 올라간 채팅/전송 파일도 14일 초과 시 자동 삭제(저장비 누적 방지). r2_transient에 기록된 키만 대상 — 미러/클레임/앱 등 영구 파일은 제외.
function _markR2Transient(key){ try{ if(key && typeof db!=='undefined' && db) db.run(`INSERT OR IGNORE INTO r2_transient (key, createdAt) VALUES (?,?)`, [String(key), Date.now()]); }catch(_){} }
function cleanupOldR2Transient(){
    try{
        if(!_r2 || typeof db==='undefined' || !db) return;
        const cut = Date.now() - CHAT_ATTACH_TTL_MS;
        db.all(`SELECT key FROM r2_transient WHERE createdAt < ?`, [cut], (e, rows) => {
            if (e || !rows || !rows.length) return;
            const { DeleteObjectCommand } = require('@aws-sdk/client-s3');
            let n = 0;
            rows.forEach(r => { try { _r2.client.send(new DeleteObjectCommand({ Bucket: _r2.bucket, Key: r.key })).catch(() => {}); } catch (_) {} db.run(`DELETE FROM r2_transient WHERE key=?`, [r.key]); n++; });
            if (n) console.log('🧹 R2 전송파일 정리:', n, '개(14일 초과)');
        });
    } catch (_) {}
}
setTimeout(cleanupOldR2Transient, 60000);
setInterval(cleanupOldR2Transient, 6 * 60 * 60 * 1000);

// 실제 비대칭 디지털 서명 알고리즘(ECDSA) 
// 🔐 서명 키페어 — 매 부팅 재생성(=재시작마다 서명 불일치, 크론 재시작 시 특히) 방지: 디스크 영속화(gitignore된 signing_keys.json).
let publicKey, privateKey;
(function () {
    const KEY_PATH = path.join(__dirname, 'signing_keys.json');
    try {
        if (fs.existsSync(KEY_PATH)) { const j = JSON.parse(fs.readFileSync(KEY_PATH, 'utf8')); publicKey = j.publicKey; privateKey = j.privateKey; }
    } catch (_) {}
    if (!publicKey || !privateKey) {
        const kp = crypto.generateKeyPairSync('ec', { namedCurve: 'prime256v1', publicKeyEncoding: { type: 'spki', format: 'pem' }, privateKeyEncoding: { type: 'pkcs8', format: 'pem' } });
        publicKey = kp.publicKey; privateKey = kp.privateKey;
        try { fs.writeFileSync(KEY_PATH, JSON.stringify({ publicKey, privateKey }), { mode: 0o600 }); } catch (e) { console.warn('서명키 저장 실패', e && e.message); }
    }
})();

// 열 때마다 서버에 새 버전인지 묻되(항상 최신), 바뀌지 않았으면 304로 끝내 1MB를 다시 받지 않는다
app.get('/', (req, res) => { res.set('Cache-Control', 'no-cache'); res.sendFile('index.html', { root: __dirname, cacheControl: false }); });

// ===================== #10/#11: Alpha K 외부 공유 링크(실제·14일 만료) + 이메일 발송 =====================
let nodemailer = null;
try { nodemailer = require('nodemailer'); } catch (e) { console.warn("⚠️ nodemailer 미설치 — 이메일 발송 기능을 쓰려면 'npm install nodemailer' 하세요."); }
// 📄 PDF 생성(KICC 가맹점 심사표) — 옵셔널. 없으면 PDF/자동메일 비활성 + 설치 안내. ('npm install pdfkit')
let PDFDocument = null;
try { PDFDocument = require('pdfkit'); } catch (e) { console.warn("⚠️ pdfkit 미설치 — 가맹점 심사 PDF 기능을 쓰려면 'npm install pdfkit' 하세요."); }

const SHARE_TTL_MS = 14 * 24 * 60 * 60 * 1000; // 14일
function _shareBaseUrl(req) {
    const proto = (req.headers['x-forwarded-proto'] || req.protocol || 'http').split(',')[0].trim();
    const host = req.headers['x-forwarded-host'] || req.headers.host;
    return `${proto}://${host}`;
}
function _escapeHtml(s) {
    return String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;' }[c]));
}

// ===================== 🖥 원격 도우미(무설치 exe) 배포 =====================
// agent/ 는 git 미추적 폴더 → git reset --hard 에도 보존(exe·버전 파일 유지). 빌드한 exe를 여기에 두면 배포됨.
const RC_AGENT_DIR = path.join(__dirname, 'agent');
try { fs.mkdirSync(RC_AGENT_DIR, { recursive: true }); } catch (_) {}

// ☁️ 앱 설치파일(APP_Setup.exe/Alpha K.apk)을 R2로 동기화 → 다운로드 전송비 무료. 크기 같으면 스킵(변경 시에만 업로드).
function _syncAppToR2() {
    if (!_r2) return;
    try {
        const { PutObjectCommand, HeadObjectCommand } = require('@aws-sdk/client-s3');
        const _apk = _resolveApk();
        const _crypto = require('crypto');
        // ⬆️ electron-updater 피드: APP_Setup.exe + latest.yml(버전정보) + .blockmap(차등 다운로드). agent/ 에 있으면 함께 R2로.
        [{ name: 'APP_Setup.exe', ct: 'application/octet-stream' },
         { name: 'latest.yml', ct: 'text/yaml' },
         { name: 'APP_Setup.exe.blockmap', ct: 'application/octet-stream' }
        ].concat(_apk ? [{ name: _apk.name, ct: 'application/vnd.android.package-archive' }] : []).forEach(fi => {
            const fp = path.join(RC_AGENT_DIR, fi.name);
            if (!fs.existsSync(fp)) return;
            const buf = fs.readFileSync(fp);
            const size = buf.length;
            // ⚠️ 크기가 같아도 내용이 바뀔 수 있다(예: 앱 버전업이 동일 크기) → 내용 해시(ETag=MD5)로 비교해 다르면 업로드.
            const md5 = _crypto.createHash('md5').update(buf).digest('hex');
            _r2.client.send(new HeadObjectCommand({ Bucket: _r2.bucket, Key: 'app/' + fi.name }))
                .then(h => { const etag = String(h.ETag || '').replace(/"/g, '').toLowerCase(); if (etag !== md5) throw new Error('diff'); })
                .catch(() => { _r2.client.send(new PutObjectCommand({ Bucket: _r2.bucket, Key: 'app/' + fi.name, Body: buf, ContentType: fi.ct, CacheControl: (fi.name === 'latest.yml' ? 'no-cache, max-age=0' : 'public, max-age=86400') })).then(() => console.log('☁️ 앱 파일 R2 업로드:', fi.name, size, md5.slice(0, 8))).catch(e => console.warn('앱 R2 업로드 실패', fi.name, e && e.message)); });
        });
    } catch (e) { console.warn('_syncAppToR2:', e && e.message); }
}
setTimeout(_syncAppToR2, 8000);

// 📢 [신규 버전 공지] 앱 새 버전이 올라오면(latest.yml version 변경) 모든 '고객센터' 대화방(이재준과의 DM)에
//    업데이트 링크+안내 메시지를 자동 전송 + 웹푸시. 자동 재실행이 불안정한 환경 대비 '확실한 수동 안내' 경로.
//    중복 공지 방지: 마지막 공지 버전을 agent/.app_announced_ver 파일에 기록.
const _CS_ADMIN = '이재준';   // 고객센터 관리자 계정(room_msg_<user>_이재준)
const _APP_DL_URL = 'https://earth.rayaox.com/download/APP_Setup.exe';
function _announcedVerPath() { return path.join(RC_AGENT_DIR, '.app_announced_ver'); }
function _readLatestYmlVer() { try { const y = fs.readFileSync(path.join(RC_AGENT_DIR, 'latest.yml'), 'utf8'); const m = y.match(/version:\s*['"]?([0-9][0-9.]*)/i); return m ? m[1] : ''; } catch (_) { return ''; } }
function _announceNewVersionIfNeeded() {
    try {
        const ver = _readLatestYmlVer(); if (!ver) return;
        let prev = ''; try { prev = fs.readFileSync(_announcedVerPath(), 'utf8').trim(); } catch (_) {}
        if (prev === ver) return;   // 이미 공지한 버전
        const date = new Date().toISOString();
        const msg = '📢 Alpha K 새 버전 v' + ver + ' 업데이트 안내\n\n'
            + '새 버전이 나왔습니다. 아래 링크에서 설치 파일을 받아 실행하시면 최신 버전으로 업데이트됩니다.\n\n'
            + '⬇️ 다운로드: ' + _APP_DL_URL + '\n\n'
            + '설치가 끝나면 앱이 자동으로 다시 열립니다. (자동으로 안 열리면 바탕화면의 Alpha K 아이콘으로 다시 열어주세요.)';
        // 📌 전체 가입자 각자의 '고객센터(이재준)' 대화방에 안내 전송(방이 없으면 메시지 삽입으로 생성). 클라이언트 roomId 규칙과 동일: room_msg_<sorted names>.
        db.all(`SELECT name FROM users WHERE name IS NOT NULL AND name <> ?`, [_CS_ADMIN], (e, rows) => {
            if (e) { console.warn('[버전공지] 사용자 조회 실패', e && e.message); return; }
            let n = 0;
            (rows || []).forEach(u => {
                const name = u.name; if (!name || name === '__system__') return;
                const roomId = 'room_msg_' + [name, _CS_ADMIN].sort().join('_');
                db.run(`INSERT INTO chats (roomId, sender, senderPic, message, date, created_at) VALUES (?, ?, NULL, ?, ?, ?)`, [roomId, _CS_ADMIN, msg, date, date], function () {
                    try { _emitToRoomUsers(roomId, 'receive_message', { roomId, sender: _CS_ADMIN, senderPic: null, message: msg, id: this.lastID, date }); } catch (_) {}
                    try { sendPushToUser(name, { title: '📢 Alpha K 새 버전 v' + ver, body: '업데이트가 나왔습니다. 눌러서 다운로드 링크를 확인하세요.', data: { roomId } }); } catch (_) {}
                });
                n++;
            });
            try { fs.writeFileSync(_announcedVerPath(), ver); } catch (_) {}
            console.log('[버전공지] v' + ver + ' → 사용자 ' + n + '명 고객센터 방에 안내 전송');
        });
    } catch (e) { console.warn('_announceNewVersionIfNeeded:', e && e.message); }
}
setTimeout(_announceNewVersionIfNeeded, 15000);   // 배포 후 pm2 재시작 시 1회 자동 체크(버전 바뀐 경우에만 공지)

// 🗑 [항목4] R2 리텐션 — 접두사별 보관일 초과분 자동 삭제(용량 무한증가 방지). 앱 파일(app/*)·백업(backup/*)은 별도 관리.
//   att_(채팅 첨부, 소형) = 90일 / big_(대용량 전송, CT 등) = 30일. 대용량은 임시 중계이므로 더 짧게 회수해 10GB 무료 한도 유지.
function _r2RetentionSweepPrefix(prefix, days) {
    if (!_r2) return;
    try {
        const { ListObjectsV2Command, DeleteObjectsCommand } = require('@aws-sdk/client-s3');
        const cutoff = Date.now() - (days || 90) * 24 * 60 * 60 * 1000;
        let token, toDel = [];
        const rx = new RegExp('^' + prefix + '(\\d+)_');
        const run = () => _r2.client.send(new ListObjectsV2Command({ Bucket: _r2.bucket, Prefix: prefix, ContinuationToken: token }))
            .then(out => {
                (out.Contents || []).forEach(o => { const m = rx.exec(o.Key || ''); if (m && Number(m[1]) < cutoff) toDel.push({ Key: o.Key }); });
                if (out.IsTruncated) { token = out.NextContinuationToken; return run(); }
                for (let i = 0; i < toDel.length; i += 1000) { _r2.client.send(new DeleteObjectsCommand({ Bucket: _r2.bucket, Delete: { Objects: toDel.slice(i, i + 1000) } })).catch(() => {}); }
                if (toDel.length) console.log('🗑 R2 리텐션 삭제(' + prefix + ', ' + (days || 90) + '일):', toDel.length);
            }).catch(e => console.warn('R2 리텐션 스윕(' + prefix + '):', e && e.message));
        run();
    } catch (e) {}
}
function _r2RetentionSweep() { _r2RetentionSweepPrefix('att_', 90); _r2RetentionSweepPrefix('big_', 30); }
setTimeout(_r2RetentionSweep, 60 * 1000);
setInterval(_r2RetentionSweep, 24 * 60 * 60 * 1000);

// 📊 [항목4] R2 사용량 집계(접두사별 바이트/개수) — 관리자 화면에서 10GB 무료 한도 모니터링. 무료 조회(Class B).
function _r2Usage(cb) {
    if (!_r2) return cb(new Error('R2 미설정'));
    try {
        const { ListObjectsV2Command } = require('@aws-sdk/client-s3');
        const groups = {};
        const bucketOf = (k) => { const m = /^(backup|app|big|att)/.exec(k); return m ? m[1] : 'etc'; };
        let token, total = 0;
        const run = () => _r2.client.send(new ListObjectsV2Command({ Bucket: _r2.bucket, ContinuationToken: token }))
            .then(out => {
                (out.Contents || []).forEach(o => { const g = bucketOf(o.Key || ''); groups[g] = groups[g] || { bytes: 0, count: 0 }; groups[g].bytes += (o.Size || 0); groups[g].count++; total += (o.Size || 0); });
                if (out.IsTruncated) { token = out.NextContinuationToken; return run(); }
                cb(null, { total, freeLimit: 10 * 1024 * 1024 * 1024, groups });
            }).catch(e => cb(e));
        run();
    } catch (e) { cb(e); }
}

// ☁️ R2 CORS — 브라우저가 프리사인 URL로 직접 PUT/GET 가능하게(멀티파트 대용량 업로드용). ETag 노출 필수.
function _r2SetCors() {
    if (!_r2) return;
    try {
        const { PutBucketCorsCommand } = require('@aws-sdk/client-s3');
        _r2.client.send(new PutBucketCorsCommand({ Bucket: _r2.bucket, CORSConfiguration: { CORSRules: [{ AllowedOrigins: ['*'], AllowedMethods: ['GET', 'PUT', 'HEAD'], AllowedHeaders: ['*'], ExposeHeaders: ['ETag'], MaxAgeSeconds: 3600 }] } }))
            .then(() => console.log('☁️ R2 CORS 설정 완료')).catch(e => console.warn('R2 CORS 설정 실패:', e && e.message));
    } catch (e) {}
}
setTimeout(_r2SetCors, 9000);

// ☁️ 대용량 파일 재개가능 전송(멀티파트) — 브라우저가 R2로 직접 업로드(서버 대역폭 0). 끊겨도 이어받기.
app.post('/api/bigfile/start', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    if (!_r2) return res.status(400).json({ error: 'R2 미설정' });
    const { filename, mime } = req.body || {};
    let ext = path.extname(String(filename || '')).slice(0, 12).replace(/[^.\w]/g, ''); if (!ext) ext = '.bin';
    const key = 'big_' + Date.now() + '_' + crypto.randomBytes(6).toString('hex') + ext;
    const { CreateMultipartUploadCommand } = require('@aws-sdk/client-s3');
    _r2.client.send(new CreateMultipartUploadCommand({ Bucket: _r2.bucket, Key: key, ContentType: mime || 'application/octet-stream' }))
        .then(o => res.json({ success: true, key, uploadId: o.UploadId, partSize: 8 * 1024 * 1024, url: _r2.publicBase + '/' + key }))
        .catch(e => res.status(500).json({ error: e.message }));
});
app.post('/api/bigfile/sign', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    if (!_r2) return res.status(400).json({ error: 'R2 미설정' });
    const { key, uploadId, partNumber } = req.body || {};
    const { UploadPartCommand } = require('@aws-sdk/client-s3');
    const { getSignedUrl } = require('@aws-sdk/s3-request-presigner');
    getSignedUrl(_r2.client, new UploadPartCommand({ Bucket: _r2.bucket, Key: key, UploadId: uploadId, PartNumber: Number(partNumber) }), { expiresIn: 3600 })
        .then(url => res.json({ success: true, url })).catch(e => res.status(500).json({ error: e.message }));
});
app.post('/api/bigfile/list', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    if (!_r2) return res.status(400).json({ error: 'R2 미설정' });
    const { key, uploadId } = req.body || {};
    const { ListPartsCommand } = require('@aws-sdk/client-s3');
    _r2.client.send(new ListPartsCommand({ Bucket: _r2.bucket, Key: key, UploadId: uploadId }))
        .then(o => res.json({ success: true, parts: (o.Parts || []).map(p => ({ PartNumber: p.PartNumber, ETag: p.ETag, Size: p.Size })) }))
        .catch(e => res.status(500).json({ error: e.message }));
});
app.post('/api/bigfile/complete', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    if (!_r2) return res.status(400).json({ error: 'R2 미설정' });
    const { key, uploadId, parts } = req.body || {};
    const { CompleteMultipartUploadCommand } = require('@aws-sdk/client-s3');
    const ordered = (parts || []).slice().sort((a, b) => a.PartNumber - b.PartNumber);
    _r2.client.send(new CompleteMultipartUploadCommand({ Bucket: _r2.bucket, Key: key, UploadId: uploadId, MultipartUpload: { Parts: ordered } }))
        .then(() => { _markR2Transient(key); res.json({ success: true, url: _r2.publicBase + '/' + key }); }).catch(e => res.status(500).json({ error: e.message }));
});
app.post('/api/bigfile/abort', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    if (!_r2) return res.json({ success: true });
    const { key, uploadId } = req.body || {};
    const { AbortMultipartUploadCommand } = require('@aws-sdk/client-s3');
    _r2.client.send(new AbortMultipartUploadCommand({ Bucket: _r2.bucket, Key: key, UploadId: uploadId })).then(() => res.json({ success: true })).catch(() => res.json({ success: true }));
});
// ============ 📁 2A: 기기 등록 / 목록 (다중기기 + 공유폴더 상태) ============
app.post('/api/devices/register', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const { deviceId, name, platform, hasFolder, folderName } = req.body || {};
    if (!deviceId) return res.status(400).json({ error: 'deviceId 필요' });
    const now = Date.now();
    db.run(`INSERT INTO devices (deviceId, userName, name, platform, hasFolder, folderName, lastSeen, created)
            VALUES (?,?,?,?,?,?,?,?)
            ON CONFLICT(deviceId) DO UPDATE SET userName=excluded.userName, name=excluded.name, platform=excluded.platform,
              hasFolder=excluded.hasFolder, folderName=excluded.folderName, lastSeen=excluded.lastSeen`,
        [deviceId, me, name || '내 기기', platform || '', hasFolder ? 1 : 0, folderName || '', now, now],
        function (e) {
            if (e) return res.status(500).json({ error: e.message });
            db.all(`SELECT deviceId, name, platform, hasFolder, folderName, lastSeen FROM devices WHERE userName=? ORDER BY lastSeen DESC`, [me],
                (e2, rows) => res.json({ success: true, devices: rows || [] }));
        });
});
app.get('/api/devices', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    db.all(`SELECT deviceId, name, platform, hasFolder, folderName, lastSeen FROM devices WHERE userName=? ORDER BY lastSeen DESC`, [me],
        (e, rows) => e ? res.status(500).json({ error: e.message }) : res.json({ devices: rows || [] }));
});
app.post('/api/devices/rename', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const { deviceId, name } = req.body || {};
    if (!deviceId || !name) return res.status(400).json({ error: '값 필요' });
    db.run(`UPDATE devices SET name=? WHERE deviceId=? AND userName=?`, [name, deviceId, me],
        (e) => e ? res.status(500).json({ error: e.message }) : res.json({ success: true }));
});
// 📁 2B: 이 기기의 공유폴더 파일 인덱스 보고(전체 교체) — 반투명 합집합 표시용
app.post('/api/devices/files', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const { deviceId, files } = req.body || {};
    if (!deviceId) return res.status(400).json({ error: 'deviceId 필요' });
    const list = Array.isArray(files) ? files.slice(0, 2000) : [];
    db.serialize(() => {
        db.run(`DELETE FROM device_files WHERE deviceId=? AND userName=?`, [deviceId, me]);
        const stmt = db.prepare(`INSERT OR IGNORE INTO device_files (userName,deviceId,fname,size,hash,thumb,mime,updated) VALUES (?,?,?,?,?,?,?,?)`);
        const now = Date.now();
        for (const f of list) {
            if (!f || !f.fname) continue;
            stmt.run([me, deviceId, String(f.fname).slice(0, 300), Number(f.size) || 0,
                String(f.hash || f.fname).slice(0, 300), String(f.thumb || '').slice(0, 90000),
                String(f.mime || '').slice(0, 100), Number(f.mtime) || now]);   // updated = 파일 날짜(mtime) → 날짜 필터/정렬용
        }
        stmt.finalize((e) => {
            db.run(`UPDATE devices SET lastSeen=? WHERE deviceId=? AND userName=?`, [now, deviceId, me]);
            e ? res.status(500).json({ error: e.message }) : res.json({ success: true, count: list.length });
        });
    });
});
// 📁 2B: 내 모든 기기의 파일 합집합(해시로 그룹) — 각 파일이 어느 기기에 있는지
app.get('/api/devices/files', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    db.all(`SELECT deviceId,fname,size,hash,thumb,mime,updated FROM device_files WHERE userName=?`, [me], (e, rows) => {
        if (e) return res.status(500).json({ error: e.message });
        db.all(`SELECT deviceId,name FROM devices WHERE userName=?`, [me], (e2, devs) => {
            const dname = {}; (devs || []).forEach(d => dname[d.deviceId] = d.name);
            const g = {};
            (rows || []).forEach(r => {
                const k = r.hash || r.fname;
                if (!g[k]) g[k] = { hash: k, fname: r.fname, size: r.size, mime: r.mime, thumb: r.thumb || '', devices: [], updated: r.updated };
                if (r.thumb && !g[k].thumb) g[k].thumb = r.thumb;
                if (g[k].devices.indexOf(r.deviceId) < 0) g[k].devices.push(r.deviceId);
                if (r.updated > g[k].updated) g[k].updated = r.updated;
            });
            const files = Object.keys(g).map(k => g[k]).sort((a, b) => b.updated - a.updated);
            res.json({ files, deviceNames: dname });
        });
    });
});
// 📁 삭제: 내 계정의 모든 기기 인덱스에서 해당 파일 제거(삭제한 파일이 다른 기기에 반투명으로 남지 않게)
app.post('/api/devices/files/delete', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const { hash, fname, deviceId } = req.body || {};
    if (!hash && !fname) return res.status(400).json({ error: 'hash/fname 필요' });
    // 삭제한 그 기기의 인덱스에서만 제거(다른 기기가 같은 파일을 갖고 있으면 그 기기 것은 유지)
    const cond = hash ? 'hash=?' : 'fname=?';
    const params = [me, hash || fname];
    let q = `DELETE FROM device_files WHERE userName=? AND ${cond}`;
    if (deviceId) { q += ' AND deviceId=?'; params.push(deviceId); }
    db.run(q, params, (e) => e ? res.status(500).json({ error: e.message }) : res.json({ success: true }));
});
app.get('/download/RAY_RemoteAgent.exe', (req, res) => {
    const f = path.join(RC_AGENT_DIR, 'RAY_RemoteAgent.exe');
    if (!fs.existsSync(f)) return res.status(404).send('agent not published yet');
    res.download(f, 'RAY_RemoteAgent.exe');
});
// 📱 PWA(모바일 홈 화면 앱 설치) — manifest / service worker / 아이콘
app.get('/manifest.webmanifest', (req, res) => {
    res.type('application/manifest+json').send(JSON.stringify({
        name: 'Alpha K', short_name: 'Alpha K', start_url: '/', scope: '/',
        display: 'standalone', background_color: '#0b0b0f', theme_color: '#111111',
        icons: [
            { src: '/icon-192.png', sizes: '192x192', type: 'image/png', purpose: 'any' },
            { src: '/icon-512.png', sizes: '512x512', type: 'image/png', purpose: 'any' },
            { src: '/icon-512.png', sizes: '512x512', type: 'image/png', purpose: 'maskable' }
        ]
    }));
});
// 📱 앱 로고·아이콘(오름 아이콘.png, 512px) — 배포(relay.js)에 인라인해 서버 파일 없이도 서빙
const APP_ICON_BUF = Buffer.from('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','base64');
app.get('/icon-192.png', (req, res) => { res.type('image/png').set('Cache-Control','public, max-age=86400').send(APP_ICON_BUF); });
app.get('/icon-512.png', (req, res) => { res.type('image/png').set('Cache-Control','public, max-age=86400').send(APP_ICON_BUF); });
// 🩻🧊 [항목3] cornerstone(DICOM)·Three.js(3D) 라이브러리 같은 출처 프록시 — 브라우저 교차출처 웹워커 제약 회피.
//   R2 직접 로드는 교차출처라 워커를 다시 깨뜨리므로 불가. 대신 ① 디스크 영속(lib_cache/, 재시작·unpkg 장애에도 유지)
//   ② 버전 고정 URL이므로 immutable 1년 캐시 → 클라이언트가 최초 1회만 받고 재방문엔 0바이트 → EC2 egress 실질 제거.
const _csLibCache = {};
const LIB_CACHE_DIR = path.join(__dirname, 'lib_cache');   // git 미추적(reset --hard에도 보존)
try { fs.mkdirSync(LIB_CACHE_DIR, { recursive: true }); } catch (_) {}
async function _serveLib(res, name, url) {
    try {
        if (!_csLibCache[url]) {
            const disk = path.join(LIB_CACHE_DIR, name);
            if (fs.existsSync(disk)) {
                _csLibCache[url] = fs.readFileSync(disk);
            } else {
                const r = await fetch(url); if (!r.ok) throw new Error('upstream ' + r.status);
                _csLibCache[url] = Buffer.from(await r.arrayBuffer());
                try { fs.writeFileSync(disk, _csLibCache[url]); } catch (_) {}
            }
        }
        res.type('application/javascript').set('Cache-Control', 'public, max-age=31536000, immutable').send(_csLibCache[url]);
    } catch (e) { res.status(502).send('// lib fetch fail: ' + (e.message || e)); }
}
const _CS_LIBS = {
    'cornerstone.min.js': 'https://unpkg.com/cornerstone-core@2.3.0/dist/cornerstone.min.js',
    'dicomParser.min.js': 'https://unpkg.com/dicom-parser@1.8.13/dist/dicomParser.min.js',
    'wado.bundle.min.js': 'https://unpkg.com/cornerstone-wado-image-loader@4.1.5/dist/cornerstoneWADOImageLoader.bundle.min.js'
};
app.get('/lib/cs/:name', (req, res) => {
    const url = _CS_LIBS[req.params.name]; if (!url) return res.status(404).end();
    _serveLib(res, req.params.name, url);
});
const _THREE_LIBS = {
    'three.min.js': 'https://cdnjs.cloudflare.com/ajax/libs/three.js/r128/three.min.js',
    'PLYLoader.js': 'https://cdn.jsdelivr.net/npm/three@0.128.0/examples/js/loaders/PLYLoader.js',
    'STLLoader.js': 'https://cdn.jsdelivr.net/npm/three@0.128.0/examples/js/loaders/STLLoader.js',
    'OBJLoader.js': 'https://cdn.jsdelivr.net/npm/three@0.128.0/examples/js/loaders/OBJLoader.js',
    'OrbitControls.js': 'https://cdn.jsdelivr.net/npm/three@0.128.0/examples/js/controls/OrbitControls.js'
};
app.get('/lib/three/:name', (req, res) => {
    const url = _THREE_LIBS[req.params.name]; if (!url) return res.status(404).end();
    _serveLib(res, req.params.name, url);
});
// 🖥 실시간 뷰어(cbct_suite) 정적 서빙 — 공유폴더에서 더블클릭하면 이 뷰어가 같은 출처로 열린다.
//    같은 출처여야 blob: URL 로 넘긴 파일을 뷰어가 읽을 수 있다(교차 출처면 못 읽음).
const VIEWER_DIR = path.join(RC_AGENT_DIR, 'viewer');
const VIEWER_ASSETS = {
    'cbct_suite.html': 'text/html; charset=utf-8',
    'ict_face.js': 'application/javascript; charset=utf-8',
    'ict_facemesh.js': 'application/javascript; charset=utf-8',
    'ict_teeth.js': 'application/javascript; charset=utf-8'
};
function _serveViewerAsset(res, name) {
    const ct = VIEWER_ASSETS[name];
    if (!ct) return res.status(404).end();
    const p = path.join(VIEWER_DIR, name);
    if (!fs.existsSync(p)) return res.status(404).send('viewer not published yet');
    res.type(ct);
    res.setHeader('Cache-Control', 'no-cache, must-revalidate');   // 뷰어 수정이 즉시 반영되도록(같은 출처, 오버헤드 작음)
    res.sendFile(name, { root: VIEWER_DIR, cacheControl: false });   // 수정 시각을 함께 보내 안 바뀐 파일은 304(뷰어 한 번에 약 1.6MB 절약)
}
app.get('/cbct_suite.html', (req, res) => _serveViewerAsset(res, 'cbct_suite.html'));
app.get('/ict_face.js', (req, res) => _serveViewerAsset(res, 'ict_face.js'));
app.get('/ict_facemesh.js', (req, res) => _serveViewerAsset(res, 'ict_facemesh.js'));
app.get('/ict_teeth.js', (req, res) => _serveViewerAsset(res, 'ict_teeth.js'));
// 음성 명령 부품(메인·뷰어 공용). 뷰어와 같은 폴더에 올린다
app.get('/voice.js', (req, res) => { const p = path.join(VIEWER_DIR, 'voice.js'); if (!fs.existsSync(p)) return res.status(404).end(); res.type('application/javascript; charset=utf-8'); res.setHeader('Cache-Control', 'no-cache, must-revalidate'); res.sendFile('voice.js', { root: VIEWER_DIR, cacheControl: false }); });
// 뷰어가 배포돼 있는지 클라이언트가 확인용
app.get('/api/viewer/status', (req, res) => {
    const missing = Object.keys(VIEWER_ASSETS).filter(n => !fs.existsSync(path.join(VIEWER_DIR, n)));
    res.json({ ready: missing.length === 0, missing: missing, url: '/cbct_suite.html' });
});

app.get('/sw.js', (req, res) => {
    res.type('application/javascript').send(
        "self.addEventListener('install',e=>self.skipWaiting());\n" +
        "self.addEventListener('activate',e=>self.clients.claim());\n" +
        "self.addEventListener('fetch',function(e){ /* 네트워크 패스스루 — 설치 가능 조건 충족용 */ });\n" +
        "self.addEventListener('push',function(e){\n" +
        "  var d={}; try{ d=e.data.json(); }catch(_){ try{ d={title:'Alpha K',body:e.data&&e.data.text()}; }catch(__){ d={title:'Alpha K'}; } }\n" +
        "  var title=d.title||'Alpha K', body=d.body||'';\n" +
        "  var opts={ body:body, icon:'/icon-192.png', badge:'/icon-192.png', data:d.data||{}, tag:(d.data&&d.data.roomId)||'earth', renotify:true, requireInteraction:true, silent:false, vibrate:[300,120,300,120,300] };\n" +
        "  e.waitUntil((async function(){\n" +
        "    var cs=await self.clients.matchAll({type:'window',includeUncontrolled:true});\n" +
        "    var focused=cs.some(function(c){ return c.focused || c.visibilityState==='visible'; });\n" +
        "    if(focused){ for(var i=0;i<cs.length;i++){ try{ cs[i].postMessage({type:'earth_incoming',data:d.data||{}}); }catch(_){} } return; }\n" +   // 앱이 켜져있으면 시스템 알림 생략(앱 내부에서 처리)
        "    await self.registration.showNotification(title, opts);\n" +
        "    if(typeof d.badge==='number'){ try{ if(self.navigator&&self.navigator.setAppBadge) await self.navigator.setAppBadge(d.badge); }catch(_){} }\n" +
        "  })());\n" +
        "});\n" +
        "self.addEventListener('notificationclick',function(e){\n" +
        "  e.notification.close();\n" +
        "  var rid=e.notification.data&&e.notification.data.roomId;\n" +
        "  e.waitUntil((async function(){\n" +
        // 🔔 이미 열려있는 앱 창이 있으면 '리로드 없이' 포커스 + 대화방 열기 → 원격/로그인 세션 유지(튕김·재로그인 방지)
        "    var all=await self.clients.matchAll({type:'window',includeUncontrolled:true});\n" +
        "    if(all && all.length){ for(var i=0;i<all.length;i++){ try{ all[i].postMessage({type:'earth_open_room',roomId:rid}); }catch(_){} } var c=all[0]; try{ if('focus' in c) await c.focus(); }catch(_){} return; }\n" +
        // 열린 창이 전혀 없을 때만 새로 열기(이 경우 자동로그인으로 복원)
        "    if(self.clients.openWindow) return self.clients.openWindow('/?openroom='+encodeURIComponent(rid||''));\n" +
        "  })());\n" +
        "});\n" +
        "self.addEventListener('pushsubscriptionchange',function(e){\n" +
        "  e.waitUntil((async function(){\n" +
        "    try{\n" +
        "      var old=e.oldSubscription?e.oldSubscription.endpoint:null;\n" +
        "      var vr=await fetch('/api/push/vapid'); var vj=await vr.json(); var key=vj.publicKey;\n" +
        "      function u8(b){ var p='='.repeat((4-b.length%4)%4); var s=(b+p).replace(/-/g,'+').replace(/_/g,'/'); var r=atob(s); var a=new Uint8Array(r.length); for(var i=0;i<r.length;i++)a[i]=r.charCodeAt(i); return a; }\n" +
        "      var sub=await self.registration.pushManager.subscribe({userVisibleOnly:true,applicationServerKey:u8(key)});\n" +
        "      await fetch('/api/push/resubscribe',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({oldEndpoint:old,sub:sub})});\n" +
        "    }catch(_){}\n" +
        "  })());\n" +
        "});\n"
    );
});
app.get('/icon.svg', (req, res) => {
    res.type('image/svg+xml').send(
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512">' +
        '<rect width="512" height="512" rx="104" fill="#111111"/>' +
        '<circle cx="256" cy="256" r="150" fill="none" stroke="#ffffff" stroke-width="18"/>' +
        '<path d="M106 256 h300 M256 106 v300" stroke="#ffffff" stroke-width="12" opacity="0.55"/>' +
        '<path d="M256 106 C150 190 150 322 256 406 C362 322 362 190 256 106 Z" fill="none" stroke="#ffffff" stroke-width="12" opacity="0.85"/>' +
        '</svg>'
    );
});
// 📦 앱 현재 버전 — 업데이트 시 4번째 자리를 올린다(예: 0.0.0.1 → 0.0.0.2). 클라가 표기·New 뱃지에 사용.
const APP_VERSION = '0.0.0.1';
app.get('/api/app/version', (req, res) => {
    // ✅ electron-updater 피드(latest.yml)의 semver를 우선 반환 — 앱의 rayApp.version(semver)과 직접 비교 가능하게(버전 게이트용).
    let ver = _readLatestYmlVer();
    if (!ver) { try { ver = fs.readFileSync(path.join(RC_AGENT_DIR, 'pc-version.txt'), 'utf8').trim(); } catch (_) {} }
    if (!ver) { try { const st = fs.statSync(path.join(RC_AGENT_DIR, 'APP_Setup.exe')); ver = new Date(st.mtimeMs).toISOString().slice(2, 10).replace(/-/g, '.'); } catch (_) {} }
    if (!ver) ver = APP_VERSION;
    res.json({ version: ver, url: _APP_DL_URL });
});
// 🖥 서버 내장 설치형 PC 앱(Electron) 인스톨러 — agent/ 폴더에 두면 배포됨(git 미추적, reset 보존)
app.get('/download/APP_Setup.exe', (req, res) => {
    // ☁️ R2 설정 시 R2 공개 URL로 리다이렉트(다운로드 전송비 무료). 없으면 로컬 서빙.
    if (_r2) return res.redirect(302, _r2.publicBase + '/app/APP_Setup.exe');
    const f = path.join(RC_AGENT_DIR, 'APP_Setup.exe');
    if (!fs.existsSync(f)) return res.status(404).send('app not published yet');
    res.download(f, 'APP_Setup.exe');
});
// 📱 Android APK(사이드로드) — agent/ 에 두면 배포됨. '알 수 없는 앱 허용' 후 설치.
//  ⚠️ 2026-08-27 수정 — 앱이 계속 '준비 중'으로만 보이던 원인 2가지를 함께 고침
//    1) 이름 불일치: Earth→Alpha K 리브랜딩 후에도 실제 배포본은 Earth.apk 인데 코드는 'Alpha K.apk'만 찾아
//       apk:false 로 보고됐다 → 어떤 이름으로 올려도 배포되도록 후보를 순서대로 해석한다.
//    2) 경로의 공백: Express 는 인코딩된 원본 경로로 매칭하므로 라우트에 실제 공백이 있으면
//       브라우저 요청(/download/Alpha%20K.apk)과 절대 매칭되지 않는다 → 공백 없는 주소를 정식으로 쓴다.
const APK_CANDIDATES = ['Alpha K.apk', 'AlphaK.apk', 'Earth.apk'];
function _resolveApk() {
    for (const name of APK_CANDIDATES) {
        const p = path.join(RC_AGENT_DIR, name);
        if (fs.existsSync(p)) { const st = fs.statSync(p); return { name, path: p, size: st.size, mtime: st.mtimeMs }; }
    }
    return null;
}
// 배포 버전 — agent/apk-version.txt 가 있으면 그 값, 없으면 파일 시각으로 대체(항상 무언가는 보이게).
function _apkVersion(f) {
    try { const v = fs.readFileSync(path.join(RC_AGENT_DIR, 'apk-version.txt'), 'utf8').trim(); if (v) return v; } catch (_) {}
    return f ? new Date(f.mtime).toISOString().slice(0, 16).replace(/[-:T]/g, '') : '';
}
// 앱 최신 versionCode — agent/apk-versioncode.txt (배포 시 기록). 앱이 자기 versionCode와 비교해 '업데이트 있음' 표시.
function _apkVersionCode() {
    try { return parseInt(fs.readFileSync(path.join(RC_AGENT_DIR, 'apk-versioncode.txt'), 'utf8').trim(), 10) || 0; } catch (_) { return 0; }
}
// 안드로이드 앱 버전명(예: 2.1.4) — agent/apk-versionname.txt. 다운로드 UI에 플랫폼별 버전 표기용.
function _apkVersionName() {
    try { return fs.readFileSync(path.join(RC_AGENT_DIR, 'apk-versionname.txt'), 'utf8').trim() || ''; } catch (_) { return ''; }
}
const APK_URL = '/download/AlphaK.apk';   // 정식 주소(공백 없음)
// 옛 주소도 계속 받아 준다 — 이미 배포된 안내문·링크가 깨지지 않도록.
app.get([APK_URL, '/download/app.apk', '/download/Alpha%20K.apk', '/download/Earth.apk'], (req, res) => {
    const f = _resolveApk();
    if (!f) return res.status(404).send('apk not published yet');
    // ⚠️ 파일명이 늘 AlphaK.apk 로 같아 브라우저/CDN이 옛 APK를 캐시함 → 버전 캐시버스터 + no-store 로 항상 최신 받게.
    res.set('Cache-Control', 'no-store, no-cache, must-revalidate');
    // R2 로 보내면 다운로드 전송비가 무료다. 실제 올라가 있는 이름 그대로 보낸다.
    if (_r2) return res.redirect(302, _r2.publicBase + '/app/' + encodeURIComponent(f.name) + '?v=' + _apkVersionCode() + '_' + Math.floor(f.mtime));
    res.type('application/vnd.android.package-archive');
    res.download(f.path, 'AlphaK.apk');
});
// TWA(APK) 도메인 검증용 — PWABuilder/Bubblewrap이 준 assetlinks.json 을 agent/assetlinks.json 로 올리면 제공됨
app.get('/.well-known/assetlinks.json', (req, res) => {
    const f = path.join(RC_AGENT_DIR, 'assetlinks.json');
    if (!fs.existsSync(f)) return res.status(404).json([]);
    res.type('application/json').send(fs.readFileSync(f, 'utf8'));
});

// ===================== 🔔 웹 푸시 알림(카톡식) =====================
let webpush = null, VAPID_PUB = '';
const pushBadge = new Map();   // userName -> 미확인 알림 수(앱 아이콘 뱃지)
try {
    webpush = require('web-push');
    const vp = path.join(RC_AGENT_DIR, 'vapid.json');
    let keys;
    if (fs.existsSync(vp)) keys = JSON.parse(fs.readFileSync(vp, 'utf8'));
    else { keys = webpush.generateVAPIDKeys(); fs.writeFileSync(vp, JSON.stringify(keys)); }
    VAPID_PUB = keys.publicKey;
    webpush.setVapidDetails('mailto:admin@rayaox.com', keys.publicKey, keys.privateKey);
    console.log('🔔 web-push 준비 완료');
} catch (e) { console.warn('⚠️ web-push 비활성:', e && e.message); }

// ===================== 🔔 FCM(네이티브 앱 푸시, 카톡식) =====================
// 안드로이드 네이티브 앱(Alpha K)용 Firebase Cloud Messaging 발송.
//   자격증명: agent/serviceAccountKey.json (git 미추적) 또는 env GOOGLE_APPLICATION_CREDENTIALS.
//   키가 없으면 조용히 비활성(웹푸시로 폴백) — 절대 프로세스를 죽이지 않는다.
let fcm = null;
try {
    const admin = require('firebase-admin');
    const cands = [
        process.env.FCM_SERVICE_ACCOUNT || '',
        path.join(RC_AGENT_DIR, 'serviceAccountKey.json'),
        path.join(__dirname, 'serviceAccountKey.json'),
        process.env.GOOGLE_APPLICATION_CREDENTIALS || ''
    ].filter(Boolean);
    const keyPath = cands.find(p => { try { return fs.existsSync(p); } catch (_) { return false; } });
    if (!keyPath) throw new Error('serviceAccountKey.json 없음 (agent/ 에 배치 필요)');
    const svc = JSON.parse(fs.readFileSync(keyPath, 'utf8'));
    if (!admin.apps.length) admin.initializeApp({ credential: admin.credential.cert(svc) });
    fcm = admin.messaging();
    console.log('🔔 FCM 준비 완료 (project:', svc.project_id + ')');
} catch (e) { console.warn('⚠️ FCM 비활성:', e && e.message); }

// 특정 사용자의 모든 네이티브 앱 기기로 FCM data 메시지 발송(오프라인 여부와 무관 — OS가 알림 표시).
//   data-only 로 보내 앱이 항상 커스텀 알림을 만든다(포그라운드/백그라운드/종료 일관).
function sendFcmToUser(name, payload) {
    if (!fcm || !name) return;
    db.all(`SELECT token FROM fcm_tokens WHERE userName = ?`, [name], (e, rows) => {
        const tokens = (rows || []).map(r => r.token).filter(Boolean);
        if (!tokens.length) return;
        const roomId = (payload && payload.data && payload.data.roomId) ? String(payload.data.roomId) : '';
        const data = {
            title: String((payload && payload.title) || 'Alpha K'),
            body: String((payload && payload.body) || ''),
            roomId: roomId,
            tag: roomId || 'alphak',
            url: String((payload && payload.url) || '/')
        };
        tokens.forEach(tok => {
            fcm.send({
                token: tok,
                data: data,
                android: { priority: 'high' }
            }).then(() => {
                console.log('[fcm] ok', name, String(tok).slice(0, 18));
            }).catch(err => {
                const code = err && err.errorInfo && err.errorInfo.code;
                console.log('[fcm] FAIL', name, code || (err && err.message));
                if (code === 'messaging/registration-token-not-registered'
                    || code === 'messaging/invalid-registration-token'
                    || code === 'messaging/invalid-argument') {
                    db.run(`DELETE FROM fcm_tokens WHERE token = ?`, [tok]);
                }
            });
        });
    });
}

// 앱이 로그인 후 FCM 토큰을 등록/갱신. (세션 인증 필수 — 남의 계정에 토큰 심기 방지)
app.post('/api/fcm/register', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const token = req.body && req.body.token;
    const platform = (req.body && req.body.platform) || 'android';
    if (!token) return res.status(400).json({ error: 'no token' });
    console.log('[fcm-reg]', me, platform, String(token).slice(0, 18), '| FCM활성:', !!fcm);
    // 같은 토큰이 계정 이동했을 수 있으므로 token 을 PK로 upsert(소유자 교체)
    db.run(`INSERT OR REPLACE INTO fcm_tokens (token, userName, platform, updated) VALUES (?, ?, ?, ?)`,
        [token, me, platform, new Date().toISOString()], () => res.json({ ok: true, fcm: !!fcm }));
});
// 🩺 앱 FCM 진단 로그(토큰 획득 실패 등) — 기기 문제 vs 등록경로 문제 구분용
app.post('/api/fcm/diag', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    console.log('[fcm-diag]', me, '|', String((req.body && req.body.reason) || '').slice(0, 80));
    res.json({ ok: true });
});
// 🩺 앱 상태 비콘(인증 불필요 — 로그인 전 상태도 진단). 앱이 열릴 때 브리지/로그인/토큰 유무를 서버 로그로 보고.
app.post('/api/fcm/beacon', (req, res) => {
    const b = req.body || {};
    console.log('[fcm-beacon] bridge:' + !!b.hasBridge + ' login:' + !!b.loggedIn + ' token:' + !!b.hasToken + '(' + (b.tokLen || 0) + ') sock:' + !!b.sock + ' sid:' + String(b.sid || '').slice(0, 8) + ' ver:' + (b.vc || '?') + ' ua:' + String(b.ua || '').slice(0, 90));
    res.json({ ok: true });
});
// 💥 앱 크래시 스택 수신(인증 불필요) — 네이티브 앱 실행 크래시 원격 진단.
app.post('/api/app/crash', (req, res) => {
    const b = req.body || {};
    console.log('[app-crash] vn:' + String(b.vn || '?') + '\n' + String(b.trace || '').slice(0, 3000));
    res.json({ ok: true });
});
app.post('/api/fcm/unregister', (req, res) => {
    const token = req.body && req.body.token; if (!token) return res.json({ ok: true });
    db.run(`DELETE FROM fcm_tokens WHERE token = ?`, [token], () => res.json({ ok: true }));
});

app.get('/api/push/vapid', (req, res) => res.json({ publicKey: VAPID_PUB }));
app.post('/api/push/subscribe', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const sub = req.body && req.body.sub;
    if (!sub || !sub.endpoint) return res.status(400).json({ error: 'no sub' });
    const isApp = (req.body && (req.body.isApp === true || req.body.isApp === 1 || req.body.isApp === '1')) ? 1 : 0;
    db.run(`INSERT OR REPLACE INTO push_subs (endpoint, userName, sub, created, isApp) VALUES (?, ?, ?, ?, ?)`,
        [sub.endpoint, me, JSON.stringify(sub), new Date().toISOString(), isApp], () => res.json({ ok: true }));
});
app.post('/api/push/unsubscribe', (req, res) => {
    const ep = req.body && req.body.endpoint; if (!ep) return res.json({ ok: true });
    db.run(`DELETE FROM push_subs WHERE endpoint = ?`, [ep], () => res.json({ ok: true }));
});
// 구독 회전(pushsubscriptionchange) 시 SW가 인증 없이 호출 — 옛 endpoint로 사용자 매핑해 교체
app.post('/api/push/resubscribe', (req, res) => {
    const oldEp = req.body && req.body.oldEndpoint;
    const sub = req.body && req.body.sub;
    if (!sub || !sub.endpoint || !oldEp) return res.json({ ok: false });
    db.get(`SELECT userName FROM push_subs WHERE endpoint = ?`, [oldEp], (e, r) => {
        if (!r || !r.userName) return res.json({ ok: false });
        db.run(`INSERT OR REPLACE INTO push_subs (endpoint, userName, sub, created) VALUES (?, ?, ?, ?)`,
            [sub.endpoint, r.userName, JSON.stringify(sub), new Date().toISOString()],
            () => db.run(`DELETE FROM push_subs WHERE endpoint = ?`, [oldEp], () => res.json({ ok: true })));
    });
});
app.post('/api/push/clear-badge', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    pushBadge.set(me, 0); res.json({ ok: true });
});
// 🔔 내 기기로 테스트 알림 — 발신자 제외 규칙을 우회해 '나 자신'에게 보낸다(기기 알림 수신 여부 진단용).
app.post('/api/push/test', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    // 🔔 네이티브 앱(FCM)에도 테스트 발송(자기 자신)
    try { sendFcmToUser(me, { title: '🔔 알림 테스트', body: '이 알림이 보이면 앱(FCM) 푸시가 정상입니다.', data: {} }); } catch (_) {}
    db.all(`SELECT endpoint, sub FROM push_subs WHERE userName = ?`, [me], (e, rows) => {
        const n = (rows || []).length;
        if (!n) return db.get(`SELECT COUNT(*) c FROM fcm_tokens WHERE userName = ?`, [me], (e2, fr) => {
            const fc = (fr && fr.c) || 0;
            if (fc > 0) return res.json({ ok: true, subs: 0, fcm: fc, reason: '웹푸시 구독은 없지만 앱(FCM) ' + fc + '대로 발송했습니다.' });
            return res.json({ ok: false, subs: 0, fcm: 0, reason: '이 계정에 등록된 푸시 구독이 없습니다(알림 권한 미허용).' });
        });
        const body = JSON.stringify({ title: '🔔 알림 테스트', body: '이 알림이 보이면 이 기기의 푸시가 정상입니다.', data: {}, badge: 0 });
        let sent = 0, fail = 0, done = 0; const errs = [];
        rows.forEach(r => {
            let sub; try { sub = JSON.parse(r.sub); } catch (_) { done++; return; }
            webpush.sendNotification(sub, body, { urgency: 'high', TTL: 3600 })
                .then(() => { sent++; })
                .catch(err => { fail++; const sc = err && err.statusCode; errs.push(sc + ':' + ((err && err.message) || '')); if (sc === 404 || sc === 410) db.run(`DELETE FROM push_subs WHERE endpoint = ?`, [r.endpoint]); })
                .finally(() => { if (++done === n) res.json({ ok: sent > 0, subs: n, sent, fail, errors: errs }); });
        });
    });
});
// 특정 사용자에게 푸시. 🔔 앱(FCM) 우선 — 네이티브 앱 토큰이 있으면 FCM만 보내고 웹푸시는 생략
//   (둘 다 보내면 브라우저 웹푸시 알림을 탭할 때 크롬이 열려 앱 동기화가 어긋남 → 앱 우선).
function sendPushToUser(name, payload) {
    if (!name) return;
    db.all(`SELECT token FROM fcm_tokens WHERE userName = ?`, [name], (fe, frows) => {
        const appN = (frows || []).length;
        if (fcm && appN) {
            try { sendFcmToUser(name, payload); } catch (_) {}
            console.log('[push] →', name, '| 앱(FCM)', appN, '대 우선 — 웹푸시 생략');
            return;
        }
        // 🖥️ 데스크톱/웹 '앱(설치형)'이 현재 소켓 접속(로그인) 중이면 웹푸시 생략 — 앱이 네이티브 알림(rayApp.notify)으로 처리.
        //    닫힌 브라우저의 잔존 웹푸시 구독이 OS 알림을 띄워 클릭 시 크롬이 열리던 문제 방지(= 앱 로그인 중엔 앱 알림 우선).
        //    앱이 꺼져 있으면(APP_ONLINE=0) 아래 웹푸시로 브라우저/모바일 구독에 발송(모두 로그아웃 시 모바일이 받음).
        try { if (APP_ONLINE.get(name) > 0) { console.log('[push] →', name, '| 앱 소켓 접속중 — 웹푸시 생략(앱 네이티브 알림 우선)'); return; } } catch (_) {}
        _webPushToUser(name, payload);
    });
}
// 웹푸시(브라우저/PWA) — 앱 토큰이 없을 때만 호출됨. title/body/data 전달 + 뱃지 증가.
function _webPushToUser(name, payload) {
    if (!webpush || !name) { console.log('[push] skip(webpush 없음 또는 대상없음):', name); return; }
    const badge = (pushBadge.get(name) || 0) + 1; pushBadge.set(name, badge);
    const body = JSON.stringify(Object.assign({ badge: badge }, payload));
    // 📱 앱(설치형) 구독은 제외 — 앱은 네이티브 알림을 띄우므로 웹푸시로 보내면 중복/클릭 시 외부 브라우저 열림. (폰 등 비(非)앱 브라우저 구독은 그대로 발송)
    db.all(`SELECT endpoint, sub FROM push_subs WHERE userName = ? AND IFNULL(isApp,0)=0`, [name], (e, rows) => {
        const n = (rows || []).length;
        console.log('[push] →', name, '| 구독', n, '개(앱제외) |', (payload && payload.title) || '', '/', (payload && payload.body) || '');
        if (!n) return;
        (rows || []).forEach(r => {
            let sub; try { sub = JSON.parse(r.sub); } catch (_) { return; }
            // urgency:high + TTL → 절전(Doze) 상태에서도 즉시 깨워 전달(카톡식). 미전달 시 하루까지 재시도.
            webpush.sendNotification(sub, body, { urgency: 'high', TTL: 86400 })
                .then(() => console.log('[push] ok', name, String(r.endpoint).slice(0, 40)))
                .catch(err => {
                    const sc = err && err.statusCode;
                    console.log('[push] FAIL', name, 'status', sc, (err && err.body) ? String(err.body).slice(0, 120) : (err && err.message) || '');
                    if (sc === 404 || sc === 410) db.run(`DELETE FROM push_subs WHERE endpoint = ?`, [r.endpoint]);
                });
        });
    });
}
// 사용자가 현재 접속(온라인) 중인지 — 개인 룸에 소켓이 있으면 온라인
function _isUserOnline(name) {
    try { const room = io.sockets.adapter.rooms.get('user:' + name); return !!(room && room.size > 0); } catch (_) { return false; }
}
// 푸시 미리보기 문구(내부 마커는 알림 제외). 반환 ''면 푸시 안 보냄.
function _pushPreview(msg) {
    if (!msg) return '';
    if (/^\[(PRESENCE|HS|STATE|REQSTATE|REMOTE_ACCEPT|RX_DOC)/.test(msg)) return '';   // 내부/시스템 마커
    if (msg.indexOf('[FILE_ATTACH]') === 0) return '📎 파일을 보냈습니다';
    if (msg.indexOf('[VIDEO_INVITE]') === 0) return '📹 화상 통화 요청';
    if (msg.indexOf('[REMOTE_REQUEST]') === 0) return '🖥 원격제어 요청';
    if (msg.indexOf('[TRANSFER]') === 0) return '💸 송금 알림';
    if (msg.indexOf('[ORDER_') === 0 || msg.indexOf('[ITEM_SALE]') === 0 || msg.indexOf('[SETTLE]') === 0) return '🛒 주문 알림';
    return msg.length > 80 ? msg.slice(0, 80) + '…' : msg;
}
app.get('/api/rc/version', (req, res) => {
    let v = '0'; try { v = fs.readFileSync(path.join(RC_AGENT_DIR, 'version.txt'), 'utf8').trim(); } catch (_) {}
    const _apk = _resolveApk();
    res.json({ version: v, url: '/download/RAY_RemoteAgent.exe', exists: fs.existsSync(path.join(RC_AGENT_DIR, 'RAY_RemoteAgent.exe')), app: fs.existsSync(path.join(RC_AGENT_DIR, 'APP_Setup.exe')), appUrl: '/download/APP_Setup.exe', apk: !!_apk, apkUrl: APK_URL, apkVersion: _apkVersion(_apk), apkVersionCode: _apkVersionCode(), apkVersionName: _apkVersionName(), apkSize: _apk ? _apk.size : 0 });
});
// 개인화 원클릭 설치 배치 — 로그인 필요. exe 자동 다운로드 + 페어링(장기 기기 토큰) + 자동시작.
app.post('/api/rc/installer', (req, res) => {
    const t = req.headers['x-auth-token'] || (req.body && req.body._token);
    const s = t && SESSIONS.get(String(t));
    if (!s) return res.status(401).json({ error: '로그인이 필요합니다.' });
    const name = s.name;
    const agentToken = issueToken(name);   // 브라우저 로그아웃과 무관한 장기 기기 토큰
    const base = _shareBaseUrl(req);
    const safeName = String(name).replace(/["\r\n]/g, '');
    const L = [
        '@echo off',
        'chcp 65001 >nul',
        'set "DIR=%LOCALAPPDATA%\\RAYRemoteAgent"',
        'if not exist "%DIR%" mkdir "%DIR%"',
        'echo 원격 도우미를 내려받는 중...',
        'powershell -NoProfile -Command "try{ Invoke-WebRequest -Uri \'' + base + '/download/RAY_RemoteAgent.exe\' -OutFile \'%DIR%\\RAY_RemoteAgent.exe\' -UseBasicParsing }catch{ $c=0; try{ $c=[int]$_.Exception.Response.StatusCode.value__ }catch{}; if($c -eq 404){ exit 2 } else { exit 1 } }"',
        'if errorlevel 2 ( echo [안내] 서버에 원격 도우미가 아직 배포되지 않았습니다. 관리자에게 도우미 배포(원격도우미_빌드배포.bat)를 요청하세요. & pause & exit /b 2 )',
        'if errorlevel 1 ( echo [실패] 다운로드 오류. 인터넷/방화벽 확인 후 다시 실행하세요. & pause & exit /b 1 )',
        'echo 계정에 연결(페어링) 중...',
        '"%DIR%\\RAY_RemoteAgent.exe" pair ' + agentToken + ' "' + safeName + '"',
        'echo 원격 대기 시작(자동시작 등록됨)...',
        'start "" "%DIR%\\RAY_RemoteAgent.exe"',
        'echo.',
        'echo [완료] 이제 채팅에서 원격 지원을 수락하면 이 PC를 제어할 수 있습니다.',
        'timeout /t 4 >nul'
    ];
    res.json({ ok: true, filename: '원격도우미_설치.bat', bat: L.join('\r\n') });
});

// 링크 생성: 토큰 발급 + payload 저장 + 14일 만료. 실제 접속 가능한 URL 반환
app.post('/api/share/create', (req, res) => {
    const payload = req.body || {};
    const token = crypto.randomBytes(9).toString('base64url'); // 12자 내외 URL-safe 토큰
    const now = Date.now();
    const expiresAt = now + SHARE_TTL_MS;
    db.run(`INSERT INTO share_links (token, payload, createdAt, expiresAt) VALUES (?, ?, ?, ?)`,
        [token, JSON.stringify(payload), now, expiresAt], (err) => {
            if (err) return res.status(500).json({ error: err.message });
            res.json({ success: true, token, url: `${_shareBaseUrl(req)}/share/${token}`, expiresAt });
        });
});

// 링크 접속: 만료 검사 후 공유 안내 페이지 표시
app.get('/share/:token', (req, res) => {
    db.get(`SELECT payload, expiresAt FROM share_links WHERE token = ?`, [req.params.token], (err, row) => {
        if (err) return res.status(500).send('서버 오류');
        if (!row) return res.status(404).send('<meta charset="utf-8"><div style="font-family:system-ui;text-align:center;margin-top:80px;color:#374151">존재하지 않는 공유 링크입니다.</div>');
        if (Date.now() > Number(row.expiresAt || 0)) {
            return res.status(410).send('<meta charset="utf-8"><div style="font-family:system-ui;text-align:center;margin-top:80px;color:#b91c1c">⛔ 만료된 링크입니다. (유효기간 14일 경과)</div>');
        }
        let p = {}; try { p = JSON.parse(row.payload || '{}'); } catch (e) {}
        const exp = new Date(Number(row.expiresAt)).toLocaleString('ko-KR');
        const itemsHtml = (Array.isArray(p.items) ? p.items : [])
            .map(it => `<li>${_escapeHtml(it.name)} <span style="color:#9ca3af">(${_escapeHtml(it.modality||'')})</span></li>`).join('') || '<li style="color:#9ca3af">목록 없음</li>';
        res.send(`<!doctype html><html lang="ko"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Alpha K 공유</title></head>
<body style="font-family:system-ui,'Pretendard',sans-serif;background:#f3f4f6;margin:0;padding:24px;">
  <div style="max-width:520px;margin:0 auto;background:#fff;border:1px solid #e5e7eb;border-radius:14px;padding:24px;">
    <div style="font-size:18px;font-weight:800;color:#1f2937;margin-bottom:6px;">${_escapeHtml(p.title || 'Alpha K 공유 데이터')}</div>
    <div style="font-size:13px;color:#6b7280;margin-bottom:16px;">보낸 사람: ${_escapeHtml(p.by || '-')}${p.patient ? ' · 환자: ' + _escapeHtml(p.patient) : ''}</div>
    <div style="font-size:13px;color:#374151;font-weight:700;margin-bottom:6px;">공유 항목</div>
    <ul style="font-size:13px;color:#374151;line-height:1.7;margin:0 0 16px 18px;padding:0;">${itemsHtml}</ul>
    <div style="font-size:12px;color:#9ca3af;border-top:1px solid #eee;padding-top:12px;">유효기간: ${exp} 까지</div>
  </div>
</body></html>`);
    });
});

// #11: 첨부 없이 동일한 링크를 이메일로 전송. 발신은 사용자가 입력한 본인 이메일 계정으로.
app.post('/api/share/email', async (req, res) => {
    const me = requireUser(req, res); if (!me) return;   // 🔐 로그인 필수(무인증 메일 발송 오용 차단)
    const { to, link, senderEmail, senderPass, host, port } = req.body || {};
    if (!to || !link) return res.status(400).json({ error: '받는 사람/링크 누락' });
    if (!senderEmail || !senderPass) return res.status(400).json({ error: '발신 계정(본인 이메일/앱 비밀번호)을 입력하세요' });
    if (!nodemailer) return res.status(500).json({ error: "서버에 nodemailer 미설치 ('npm install nodemailer' 후 재시작)" });
    try {
        const smtpHost = host || 'smtp.gmail.com';
        const smtpPort = Number(port) || 465;
        const transporter = nodemailer.createTransport({
            host: smtpHost, port: smtpPort, secure: smtpPort === 465,
            auth: { user: senderEmail, pass: senderPass }
        });
        await transporter.sendMail({
            from: senderEmail,
            to,
            subject: '[Alpha K] 공유 링크가 도착했습니다',
            text: `Alpha K에서 데이터를 공유했습니다.\n\n아래 링크로 확인하세요 (유효기간 14일):\n${link}\n`,
            html: `<div style="font-family:system-ui,sans-serif;font-size:14px;color:#374151;line-height:1.6">
                <p>Alpha K에서 데이터를 공유했습니다.</p>
                <p>아래 링크로 확인하세요. <b>유효기간 14일</b></p>
                <p><a href="${_escapeHtml(link)}" style="color:#2563eb">${_escapeHtml(link)}</a></p></div>`
        });
        res.json({ success: true });
    } catch (e) {
        res.status(500).json({ error: (e && e.message) || '메일 발송 실패 (계정/앱 비밀번호 확인)' });
    }
});
// ============================================================================================

const server = http.createServer(app);
const io = new Server(server, { cors: { origin: "*" }, maxHttpBufferSize: 300 * 1024 * 1024 }); // 🚀 [v8+] 대형 3D/첨부 번들 지원 (300MB)
const PORT = 4000;

// 🚀 [서버 크래시 해결] 권한 충돌이 없는 안전한 현재 폴더 경로 사용
// .gitignore에 *.sqlite가 등록되어 있으므로 git pull을 해도 데이터가 보존됩니다.
const DB_PATH = path.join(__dirname, 'earth_database_master.sqlite');
const db = new sqlite3.Database(DB_PATH, (err) => {
    if (err) console.error("데이터베이스 연결 실패:", err);
    else console.log("데이터베이스 원장 연결 성공");
});
// 거래(BEGIN~COMMIT/ROLLBACK)는 한 번에 하나씩 차례로 한다. 겹치면 'transaction within a transaction' 오류로 서버가 꺼진다.
const _txQ = []; let _txOn = null;
function _txNext(){ if (_txOn || !_txQ.length) return; const one = _txOn = { fn:_txQ.shift() }; one.t = setTimeout(() => { if (_txOn !== one) return; console.error('⚠️ 끝나지 않은 거래를 되돌립니다.'); db.run('ROLLBACK'); }, 15000); try { db.serialize(one.fn); } catch (e) { console.error('거래 오류:', e && e.message); db.run('ROLLBACK'); } }
function _tx(fn){ _txQ.push(fn); _txNext(); }
const _dbRun0 = db.run.bind(db);
db.run = function (q, ...a) {
    if (q !== 'COMMIT' && q !== 'ROLLBACK') return _dbRun0(q, ...a); const cb = a.find(x => typeof x === 'function'), one = _txOn;
    return _dbRun0(q, function (e) { if (e) { console.error('거래 ' + q + ' 오류:', e.message); if (q === 'COMMIT') _dbRun0('ROLLBACK', () => {}); } if (one && _txOn === one) { clearTimeout(one.t); _txOn = null; setImmediate(_txNext); } if (cb) cb.call(this, e); });
};
// 카드 취소 기록처럼 되돌아가면 안 되는 한 줄 쓰기: 다른 거래에 섞이지 않게 차례를 기다린다
const _txRun = (q, p) => new Promise((ok, no) => _tx(() => { db.run('BEGIN IMMEDIATE'); db.run(q, p || [], function (e) { const r = this; if (e) { db.run('ROLLBACK'); return no(e); } db.run('COMMIT', (ce) => ce ? no(ce) : ok(r)); }); }));
// ⚡ [동시접속 대비] SQLite 동시성 튜닝 — WAL: 쓰기 중에도 읽기 동시 허용(기존 delete=전체잠금 직렬화 해소).
//   busy_timeout: 경합 시 즉시 SQLITE_BUSY 에러 대신 대기. synchronous=NORMAL: WAL에서 안전+성능 균형.
db.serialize(() => {
    db.run("PRAGMA journal_mode = WAL");
    db.run("PRAGMA synchronous = NORMAL");
    db.run("PRAGMA busy_timeout = 5000");
    db.run("PRAGMA wal_autocheckpoint = 1000");   // WAL 파일 과다증가 방지(약 4MB마다 체크포인트)
    db.get("PRAGMA journal_mode", [], (e, r) => { if (r) console.log("💾 SQLite journal_mode =", r.journal_mode); });
});

function initTables() {
    db.serialize(() => {
        db.run(`CREATE TABLE IF NOT EXISTS users (name TEXT PRIMARY KEY, password TEXT, realname TEXT, bank TEXT, account TEXT, balance INTEGER, profilePic TEXT, phone TEXT, email TEXT, shipping_address TEXT, reset_otp TEXT, reset_otp_expiry INTEGER, reset_otp_used INTEGER DEFAULT 0, force_pwd_change INTEGER DEFAULT 0)`);
        db.run(`CREATE TABLE IF NOT EXISTS friends (userName TEXT, friendName TEXT, UNIQUE(userName, friendName))`);
        // 🤝 친구 '신청 → 수락' (페이스북 방식). 수락되면 friends 로 옮기고 이 행은 지운다.
        db.run(`CREATE TABLE IF NOT EXISTS friend_requests (fromName TEXT, toName TEXT, createdAt INTEGER, UNIQUE(fromName, toName))`);
        db.run(`CREATE TABLE IF NOT EXISTS stores (id TEXT PRIMARY KEY, name TEXT, owner TEXT, logo TEXT, status TEXT DEFAULT 'active', background TEXT, description TEXT)`);
        db.run(`CREATE TABLE IF NOT EXISTS products (id TEXT PRIMARY KEY, storeId TEXT, type TEXT, name TEXT, description TEXT, price_stream INTEGER DEFAULT 0, price_original INTEGER DEFAULT 0, stream_time INTEGER DEFAULT 0, stream_unit TEXT DEFAULT 'd', seller TEXT, thumbnail TEXT, encryptedPayload TEXT, compression_ratio INTEGER DEFAULT 0, block_hash TEXT, ecc_signature TEXT)`);
        db.run(`CREATE TABLE IF NOT EXISTS transactions (id INTEGER PRIMARY KEY AUTOINCREMENT, buyer TEXT, seller TEXT, productId TEXT, productName TEXT, amount INTEGER, purchaseType TEXT, rawDate TEXT, date TEXT, refunded INTEGER DEFAULT 0)`);
        db.run(`CREATE TABLE IF NOT EXISTS chats (id INTEGER PRIMARY KEY AUTOINCREMENT, roomId TEXT, sender TEXT, senderPic TEXT, message TEXT, date TEXT)`);
        db.run(`CREATE INDEX IF NOT EXISTS idx_chats_roomId ON chats(roomId)`, () => {});   // ⚡ 채팅 히스토리·활성방 조회 가속
        db.run(`CREATE TABLE IF NOT EXISTS qr_checks (id TEXT PRIMARY KEY, amount INTEGER, issuer TEXT, secretKey TEXT, eccSignature TEXT, is_used INTEGER, date TEXT)`);
        db.run(`CREATE TABLE IF NOT EXISTS transfers (id INTEGER PRIMARY KEY AUTOINCREMENT, sender TEXT, receiver TEXT, amount INTEGER, date TEXT, rawDate TEXT)`);
        db.run(`CREATE TABLE IF NOT EXISTS deposits (id INTEGER PRIMARY KEY AUTOINCREMENT, user_name TEXT, sender_name TEXT, amount INTEGER, status TEXT, date TEXT, rawDate TEXT)`);
        db.run(`CREATE TABLE IF NOT EXISTS withdrawals (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, amount INTEGER, status TEXT, date TEXT, rawDate TEXT)`);
        db.run(`CREATE TABLE IF NOT EXISTS favorite_stores (id INTEGER PRIMARY KEY AUTOINCREMENT, userName TEXT, targetStore TEXT)`);
        db.run(`CREATE TABLE IF NOT EXISTS refund_requests (id INTEGER PRIMARY KEY AUTOINCREMENT, txId INTEGER, buyer TEXT, seller TEXT, productId TEXT, productName TEXT, amount INTEGER, status TEXT DEFAULT 'pending', reason TEXT, request_date TEXT, decision_date TEXT)`);

        // 🚀 [v6] 상품 주문 양식 + 보류 결제 (판매자 승인 필요)
        // status: 'pending' (작성 완료, 판매자 승인 대기) | 'approved' (결제 완료) | 'rejected' (거절) | 'cancelled' (구매자 취소)
        db.run(`CREATE TABLE IF NOT EXISTS product_orders (id INTEGER PRIMARY KEY AUTOINCREMENT, productId TEXT, buyer TEXT, seller TEXT, txId INTEGER, bundle_html TEXT, memo TEXT, form_data TEXT, pdf_filled_data TEXT, buyer_info TEXT, status TEXT DEFAULT 'approved', amount INTEGER DEFAULT 0, created_at TEXT)`);
        db.run(`CREATE TABLE IF NOT EXISTS cloud_storage (name TEXT PRIMARY KEY, purchasedBytes INTEGER DEFAULT 0, usedBytes INTEGER DEFAULT 0)`);

        // #10: Alpha K 외부 공유 링크 (실제 토큰, 14일 만료)
        db.run(`CREATE TABLE IF NOT EXISTS share_links (token TEXT PRIMARY KEY, payload TEXT, createdAt INTEGER, expiresAt INTEGER)`);
        // 🔒 통합 뷰어 DRM — 복호 키를 서버 보관, 로그인+바인딩+만료 통과 시에만 전달
        db.run(`CREATE TABLE IF NOT EXISTS viewer_files (fileId TEXT PRIMARY KEY, k TEXT, expiry INTEGER DEFAULT 0, creator TEXT, title TEXT, boundUser TEXT, firstOpenedAt INTEGER, createdAt INTEGER)`);
        db.run(`CREATE TABLE IF NOT EXISTS viewer_opens (id INTEGER PRIMARY KEY AUTOINCREMENT, fileId TEXT, userName TEXT, at INTEGER, ok INTEGER, reason TEXT)`);

        // 🔒💰 전송 파일 잠금(선택) — 금액(price>0: 수신자가 Alpha K 잔액으로 결제해야 열림)/암호(pwHash) 설정.
        //   둘 다 미설정이면 잠금 미사용(기존 공개 전송과 동일). 실제 R2 URL은 서버에만 보관, 잠금 해제 성공 시에만 전달.
        db.run(`CREATE TABLE IF NOT EXISTS locked_files (token TEXT PRIMARY KEY, owner TEXT, fileName TEXT, url TEXT, mime TEXT, size INTEGER, price INTEGER DEFAULT 0, pwHash TEXT DEFAULT '', createdAt INTEGER)`);
        db.run(`CREATE TABLE IF NOT EXISTS locked_file_unlocks (token TEXT, userName TEXT, at INTEGER, paid INTEGER DEFAULT 0, UNIQUE(token, userName))`);

        // ☁️ [항목5] 로컬 공유폴더 R2 미러 백업(유료 옵션) — 원하는 사용자만 cloud_storage 할당량으로 결제해 사용.
        //   mirror_files: 사용자별 미러된 파일 목록(rpath=공유폴더 상대경로). mirror_prefs: 사용자별 on/off.
        db.run(`CREATE TABLE IF NOT EXISTS mirror_files (userName TEXT, rpath TEXT, key TEXT, size INTEGER DEFAULT 0, mime TEXT, mtime INTEGER, PRIMARY KEY(userName, rpath))`);
        db.run(`CREATE TABLE IF NOT EXISTS r2_transient (key TEXT PRIMARY KEY, createdAt INTEGER)`);   // ☁️🧹 채팅/전송용 임시 R2 객체(14일 후 자동삭제) — 미러/클레임/앱 등 영구 파일과 구분
        db.run(`CREATE TABLE IF NOT EXISTS mirror_prefs (userName TEXT PRIMARY KEY, enabled INTEGER DEFAULT 0)`);
        // ☁️🤝 클라우드 공유 = 소유자 파일에 대한 "기간제 접근 권한"(복사 아님). 받는 사람은 만료일까지 열람·다운로드만, 용량 차감 없음.
        db.run(`CREATE TABLE IF NOT EXISTS mirror_shares (id INTEGER PRIMARY KEY AUTOINCREMENT, owner TEXT, rpath TEXT, key TEXT, size INTEGER DEFAULT 0, mime TEXT, name TEXT, toUser TEXT, createdAt INTEGER, expireAt INTEGER, UNIQUE(owner, rpath, toUser))`);
        // ☁️🚫 소유자가 클라우드에서 지운 파일 — 로컬에 남아 있어도 자동미러가 다시 올리지 않도록 제외(at 이후 수정되면 재백업).
        db.run(`CREATE TABLE IF NOT EXISTS mirror_excludes (userName TEXT, rpath TEXT, at INTEGER, PRIMARY KEY(userName, rpath))`);
        // 🧑‍⚕️ [PMS] 환자 통합 인덱스 — 여러 폴더·기기에 흩어진 동일 환자 영상을 DICOM 헤더로 묶어 '환자 카드'로 집계.
        //    patientKey = PatientID(있으면) | 없으면 'nb:'+이름+생년월일. 원본 영상은 로컬에 그대로, 메타만 서버 동기화.
        db.run(`CREATE TABLE IF NOT EXISTS pms_patients (owner TEXT, patientKey TEXT, patientId TEXT, name TEXT, dob TEXT, sex TEXT, modalities TEXT, fileCount INTEGER DEFAULT 0, lastStudy TEXT, updatedAt INTEGER, PRIMARY KEY(owner, patientKey))`);
        db.run(`CREATE TABLE IF NOT EXISTS pms_files (owner TEXT, patientKey TEXT, rootId TEXT, rootName TEXT, rpath TEXT, fname TEXT, modality TEXT, studyDate TEXT, mtime INTEGER, source TEXT DEFAULT 'dicom', PRIMARY KEY(owner, rootId, rpath))`);

        // 🔗 [비회원 외부 공유] QR+웹링크로 Alpha K 미가입 고객에게 파일 전달 → 랜딩페이지에서 가입안내 + 공유폴더 다운로드
        db.run(`CREATE TABLE IF NOT EXISTS guest_shares (token TEXT PRIMARY KEY, owner TEXT, fileName TEXT, url TEXT, mime TEXT, size INTEGER, createdAt INTEGER, expiresAt INTEGER, downloads INTEGER DEFAULT 0)`);
        // ☁️ 클라우드 파일을 가리키는 공유(접속 때마다 재프리사인 → 14일 유효). rpath가 있으면 url 대신 mirror_files에서 그때그때 서명.
        db.run(`ALTER TABLE guest_shares ADD COLUMN rpath TEXT`, () => {});
        db.run(`ALTER TABLE guest_shares ADD COLUMN mirrorOwner TEXT`, () => {});

        // 🚀 [v6] 구매로 자동 생성된 대화방 메타 (브랜드명 + 최신 상품명 + 양측 표시 동기화)
        // type: 'order' (구매 후 자동 생성, 한쪽이 leave 시 양측 종료) | 'normal' (수동 친구 추가)
        db.run(`CREATE TABLE IF NOT EXISTS chat_rooms (id INTEGER PRIMARY KEY AUTOINCREMENT, roomId TEXT UNIQUE, type TEXT DEFAULT 'normal', buyer TEXT, seller TEXT, storeId TEXT, storeName TEXT, lastProductId TEXT, lastProductName TEXT, ended INTEGER DEFAULT 0, created_at TEXT, updated_at TEXT)`);

        // 🚀 [v7p3] 상품 리뷰 (별점 + 텍스트). 한 구매자가 한 상품에 1회 작성 가능
        db.run(`CREATE TABLE IF NOT EXISTS product_reviews (id INTEGER PRIMARY KEY AUTOINCREMENT, productId TEXT, buyer TEXT, seller TEXT, rating INTEGER, review_text TEXT, skipped INTEGER DEFAULT 0, created_at TEXT)`);

        // 🚀 기존 DB 호환을 위한 마이그레이션 (컬럼 추가; 이미 있으면 에러 무시)
        db.run(`ALTER TABLE stores ADD COLUMN background TEXT`, () => {});
        db.run(`ALTER TABLE stores ADD COLUMN description TEXT`, () => {});
        // 🚀 [v6] 상점 카테고리 (브랜드 정체성)
        db.run(`ALTER TABLE stores ADD COLUMN category TEXT DEFAULT 'general'`, () => {});
        // 🧾 세금계산서용: 상점(공급자) 구분(business/individual) + 번호(사업자등록번호/주민등록번호)
        db.run(`ALTER TABLE stores ADD COLUMN bizType TEXT DEFAULT 'business'`, () => {});
        db.run(`ALTER TABLE stores ADD COLUMN bizNo TEXT`, () => {});
        // 💰 [에스크로] Admin 통합관리 상점 플래그: 1이면 이 상점 판매대금은 Admin(hi840508)이 보관→정산으로 지급
        db.run(`ALTER TABLE stores ADD COLUMN admin_managed INTEGER DEFAULT 0`, () => {});
        // 🦷 [기공소] 보철 품목/수가 config(JSON) — 상세 의뢰서의 취급 품목·수가. 캡처: 분류/보철명/수가/폰틱수가, 탭(일반보철·임플란트/덴처/교정)
        db.run(`ALTER TABLE stores ADD COLUMN rx_items TEXT`, () => {});
        db.run(`ALTER TABLE stores ADD COLUMN partner_clinics TEXT`, () => {});   // 🏥 기공소 거래 치과 정보(JSON, 홍보용·관리자 열람)
        db.run(`ALTER TABLE products ADD COLUMN rx_form INTEGER DEFAULT 0`, () => {});   // 1=기공소 의뢰서 작성용 기본 상품(가격 미정)
        db.run(`ALTER TABLE products ADD COLUMN rx_category TEXT`, () => {});   // 🦷 보철 카테고리(임플란트/프렙/기타/덴처/교정) — 상점 내부 카테고리 필터용
        // 🚀 [v6] order_orders 컬럼 추가 (구버전 DB 호환)
        db.run(`ALTER TABLE product_orders ADD COLUMN pdf_filled_data TEXT`, () => {});
        db.run(`ALTER TABLE product_orders ADD COLUMN buyer_info TEXT`, () => {});
        db.run(`ALTER TABLE product_orders ADD COLUMN status TEXT DEFAULT 'approved'`, () => {});
        db.run(`ALTER TABLE product_orders ADD COLUMN tracking TEXT`, () => {});   // 🚚 배송 송장번호(선택)
        db.run(`ALTER TABLE product_orders ADD COLUMN courier TEXT`, () => {});    // 🚚 택배사 코드
        db.run(`ALTER TABLE product_orders ADD COLUMN amount INTEGER DEFAULT 0`, () => {});
        // 💰 [에스크로] 배송완료 시각(자동확정 3일 기준) · 구매확정 시각 · Admin 보관금액 · 정산완료 여부
        db.run(`ALTER TABLE product_orders ADD COLUMN delivered_at TEXT`, () => {});
        db.run(`ALTER TABLE product_orders ADD COLUMN confirmed_at TEXT`, () => {});
        db.run(`ALTER TABLE product_orders ADD COLUMN escrow_held INTEGER DEFAULT 0`, () => {});   // Admin이 이 주문건으로 보관중인 금액(승인 시 구매자→Admin)
        db.run(`ALTER TABLE product_orders ADD COLUMN settled INTEGER DEFAULT 0`, () => {});       // 1이면 정산(상점 지급) 완료
        db.run(`ALTER TABLE product_orders ADD COLUMN settled_at TEXT`, () => {});
        db.run(`ALTER TABLE product_orders ADD COLUMN settle_month TEXT`, () => {});               // 정산 귀속월(YYYY-MM)
        db.run(`ALTER TABLE transactions ADD COLUMN refunded INTEGER DEFAULT 0`, () => {});
        db.run(`ALTER TABLE users ADD COLUMN phone TEXT`, () => {});
        db.run(`ALTER TABLE users ADD COLUMN email TEXT`, () => {});
        db.run(`ALTER TABLE users ADD COLUMN business_type TEXT DEFAULT 'individual'`, () => {});
        // 🚀 [v8+] 자격증 + 승인 워크플로우
        db.run(`ALTER TABLE users ADD COLUMN license_doc TEXT`, () => {});       // 📷 자격증(면허증) 사본 이미지 URL (가입 시 업로드) — (구) base64 호환
        db.run(`ALTER TABLE users ADD COLUMN license_no TEXT`, () => {});        // 면허(자격) 번호 — 이미지 업로드 대체
        db.run(`ALTER TABLE users ADD COLUMN approval_status TEXT DEFAULT 'approved'`, () => {});  // approved | pending | rejected
        db.run(`ALTER TABLE users ADD COLUMN approval_note TEXT`, () => {});      // 승인/거절 사유
        db.run(`ALTER TABLE users ADD COLUMN shipping_address TEXT`, () => {});
        // 🧾 세금계산서용 사업자 정보(공급받는자 자동 반영): 회원가입~발행 연결
        db.run(`ALTER TABLE users ADD COLUMN biz_no TEXT`, () => {});         // 사업자등록번호(개인=주민 대체 가능)
        db.run(`ALTER TABLE users ADD COLUMN biz_company TEXT`, () => {});    // 상호(사업자등록증상)
        db.run(`ALTER TABLE users ADD COLUMN partner_clinics TEXT`, () => {});   // 🦷 치과기공소 거래처(거래 치과) JSON 배열 — 가입 시 필수
        db.run(`ALTER TABLE users ADD COLUMN biz_ceo TEXT`, () => {});        // 대표자명
        db.run(`ALTER TABLE users ADD COLUMN biz_addr TEXT`, () => {});       // 사업장 주소
        db.run(`ALTER TABLE users ADD COLUMN biz_industry TEXT`, () => {});   // 업태
        db.run(`ALTER TABLE users ADD COLUMN biz_item TEXT`, () => {});       // 종목
        db.run(`ALTER TABLE users ADD COLUMN tax_email TEXT`, () => {});      // 세금계산서 수신 이메일
        db.run(`ALTER TABLE users ADD COLUMN biz_doc TEXT`, () => {});        // 📷 사업자등록증 사본 이미지 URL (가입 시 업로드)
        // 💳 [KICC 서브몰] 가맹점별 MID — 관리자가 KICC 발급 MID를 입력하면 가입완료(결제 가능)
        db.run(`PRAGMA secure_delete = ON`);   // 지운 값이 DB 파일에 남지 않게
        db.run(`CREATE TABLE IF NOT EXISTS merchant_apps (user TEXT PRIMARY KEY, status TEXT, data TEXT, note TEXT, consent_at TEXT, consent_ver TEXT, submitted_at TEXT, updated_at TEXT, history TEXT, rrn_enc TEXT, filed_at TEXT, kicc TEXT)`);
        db.run(`ALTER TABLE merchant_apps ADD COLUMN kicc TEXT`, () => {});   // 접수 뒤 진행(JSON)
        db.run(`ALTER TABLE merchant_apps ADD COLUMN filed_at TEXT`, () => {});
        db.run(`CREATE TABLE IF NOT EXISTS kicc_batches (id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT, by TEXT, users TEXT, recipients TEXT, status TEXT, note TEXT)`);   // 💳 카드결제(KICC) 신청
        db.run(`ALTER TABLE merchant_apps ADD COLUMN rrn_enc TEXT`, () => {});   // 대표자 주민등록번호(암호문)
        db.run(`ALTER TABLE users ADD COLUMN mid TEXT`, () => {});            // KICC가 발급한 가맹점(서브몰) MID
        db.run(`ALTER TABLE users ADD COLUMN mid_issued_at TEXT`, () => {});  // MID 입력(가입완료) 시각
        db.run(`ALTER TABLE users ADD COLUMN review_mailed INTEGER DEFAULT 0`, () => {}); // 📧 KICC 심사 PDF 자동발송 완료 플래그(중복발송 방지)
        db.run(`ALTER TABLE users ADD COLUMN created_at TEXT`, () => {});     // 가입 시각(ISO) — 심사 PDF·신규목록 정렬용
        // 💳 [회귀방지 마이그레이션] 이번 배포 이전 가입자(created_at 없음)는 결제가 막히지 않도록 MID를 'LEGACY'로 채움(심사 대상 제외). 신규 가입만 MID 심사 대상.
        db.run(`UPDATE users SET mid='LEGACY', mid_issued_at=COALESCE(mid_issued_at, datetime('now')) WHERE IFNULL(mid,'')='' AND IFNULL(created_at,'')='' AND IFNULL(business_type,'individual') IN ('dental_lab','dental_clinic','medical','pharmacy','medical_wholesale')`, () => {});
        db.run(`ALTER TABLE users ADD COLUMN reset_otp TEXT`, () => {});
        db.run(`ALTER TABLE users ADD COLUMN reset_otp_expiry INTEGER`, () => {});
        db.run(`ALTER TABLE users ADD COLUMN reset_otp_used INTEGER DEFAULT 0`, () => {});
        db.run(`ALTER TABLE users ADD COLUMN privacy_agreed_at TEXT`, () => {});   // 🔐 개인정보 수집·이용 동의 시각
        db.run(`ALTER TABLE users ADD COLUMN terms_agreed_at TEXT`, () => {});     // 📜 회원가입 동의서(이용약관) 동의 시각
        db.run(`ALTER TABLE users ADD COLUMN force_pwd_change INTEGER DEFAULT 0`, () => {});
        db.run(`ALTER TABLE transfers ADD COLUMN rawDate TEXT`, () => {});
        db.run(`ALTER TABLE transfers ADD COLUMN memo TEXT`, () => {});   // 💰 정산 입금 상세(정산에 포함된 판매 항목 JSON)
        db.run(`ALTER TABLE deposits ADD COLUMN rawDate TEXT`, () => {});
        db.run(`ALTER TABLE withdrawals ADD COLUMN rawDate TEXT`, () => {});
        // 🚀 products: 패키지 메타 (대표 파일 + PDF + 추가 파일 묶음 JSON)
        db.run(`ALTER TABLE products ADD COLUMN package_data TEXT`, () => {});
        db.run(`ALTER TABLE products ADD COLUMN is_package INTEGER DEFAULT 0`, () => {});
        db.run(`ALTER TABLE products ADD COLUMN link_url TEXT`, () => {});   // 🔗 링크 상품(외부 홈페이지 연결) — Admin 전용
        // 💳 [PG 카드결제] 결제수단·PG 승인번호 기록. balance=잔액결제, card=외부 카드(구매자 지갑 미차감). 실 PG 연동 대비.
        db.run(`ALTER TABLE transactions ADD COLUMN pay_method TEXT`, () => {});
        db.run(`ALTER TABLE transactions ADD COLUMN pg_approval TEXT`, () => {});
        db.run(`ALTER TABLE product_orders ADD COLUMN pay_method TEXT`, () => {});
        db.run(`ALTER TABLE product_orders ADD COLUMN pg_approval TEXT`, () => {});
        db.run(`ALTER TABLE product_orders ADD COLUMN remake_of INTEGER`, () => {});   // 🔁 리메이크/리페어: 원주문 id
        db.run(`ALTER TABLE transactions ADD COLUMN make_kind TEXT`, () => {});         // 🦷 기공: 신규제작/리메이크/리페어 구분
        db.run(`ALTER TABLE chat_rooms ADD COLUMN expire_at INTEGER`, () => {});        // ⏱ 거절 후 자동 삭제 예정 시각(epoch ms)
        db.run(`ALTER TABLE chat_rooms ADD COLUMN expire_after_id INTEGER`, () => {});  // 이 chat id 이후 새 대화 없으면 삭제
        db.run(`CREATE TABLE IF NOT EXISTS chat_hidden (user TEXT, roomId TEXT, hidden_at TEXT)`, () => {});   // 🗑 사용자가 삭제(퇴장)한 대화방(본인 목록에서 숨김)
        // 📁 2A: 다중기기 공유폴더 — 한 계정의 여러 기기와 각 기기의 공유폴더 지정 상태를 추적
        db.run(`CREATE TABLE IF NOT EXISTS devices (deviceId TEXT PRIMARY KEY, userName TEXT, name TEXT, platform TEXT, hasFolder INTEGER DEFAULT 0, folderName TEXT, lastSeen INTEGER, created INTEGER)`, () => {});
        // 📁 2B(기반): 기기별 공유폴더 파일 인덱스 — 반투명 썸네일(합집합 표시)용. 해시로 중복 제거.
        db.run(`CREATE TABLE IF NOT EXISTS device_files (id INTEGER PRIMARY KEY AUTOINCREMENT, userName TEXT, deviceId TEXT, fname TEXT, size INTEGER, hash TEXT, thumb TEXT, mime TEXT, updated INTEGER, UNIQUE(deviceId, hash))`, () => {});
        db.run(`ALTER TABLE chats ADD COLUMN created_at TEXT`, () => {});   // ⏱ ISO 타임스탬프(고객센터 24h 자동삭제 기준)
        db.run(`ALTER TABLE users ADD COLUMN card_pw TEXT`, () => {});   // (선택) 회원가입 시 카드 비밀번호 4자리 — 실 PG 대비 저장만, 현재 미검증
        db.run(`ALTER TABLE users ADD COLUMN postal_code TEXT`, () => {});    // 🏷 우편번호
        db.run(`ALTER TABLE users ADD COLUMN office_phone TEXT`, () => {});   // ☎ 사무실 전화번호(phone=핸드폰)
        db.run(`ALTER TABLE users ADD COLUMN pay_pin_hash TEXT`, () => {});   // 💳 간편결제 비밀번호(6자리) — pbkdf2 해시(salt$hash)로만 저장
        db.run(`ALTER TABLE users ADD COLUMN pay_pin_fail INTEGER DEFAULT 0`, () => {});   // 결제PIN 연속 실패 횟수(5회 잠금)
        // 🫆 [생체인증] 결제용 WebAuthn(플랫폼 인증기=지문/Face) 자격증명. publicKey=SPKI(base64). 결제PIN 대체.
        db.run(`CREATE TABLE IF NOT EXISTS webauthn_creds (id INTEGER PRIMARY KEY AUTOINCREMENT, userName TEXT, credId TEXT, publicKey TEXT, created_at TEXT, UNIQUE(credId))`, () => {});
        // 💳 [KICC PG 대비] 실 PG(KICC 이지페이 등) 취소·환불 시 필요한 거래 고유번호(TID) 저장. pg_approval=승인번호와 별개.
        db.run(`ALTER TABLE transactions ADD COLUMN pg_tid TEXT`, () => {});
        db.run(`ALTER TABLE product_orders ADD COLUMN pg_tid TEXT`, () => {});
        db.run(`ALTER TABLE product_orders ADD COLUMN patientKey TEXT`, () => {});   // 🧑‍⚕️ 주문의 환자키 — 주문방에서 받은 파일을 이 환자에 귀속할 때 사용
        // 💸 [정산 자동 지급] 정산금은 인앱 잔액 적립이 아니라 '판매자 등록계좌로 직접 지급'된다. 그 지급 기록(원장).
        //   status: paid(지급처리) | failed. auto=1이면 정산예정일 도래로 자동지급. items=포함 주문 상세, orderIds=정산된 주문 id들.
        db.run(`CREATE TABLE IF NOT EXISTS payouts (id INTEGER PRIMARY KEY AUTOINCREMENT, seller TEXT, amount INTEGER, bank TEXT, account TEXT, accountHolder TEXT, salesTotal INTEGER, payFee INTEGER, month TEXT, items TEXT, orderIds TEXT, status TEXT DEFAULT 'paid', auto INTEGER DEFAULT 0, date TEXT, rawDate TEXT, paid_at TEXT)`, () => {});
        // 🏦 [펌뱅킹/오픈뱅킹] 실 이체 추적: provider(mock|openbanking|firmbanking), transfer_ref(은행 거래고유번호), fail_reason.
        //   status 의미 — manual/paid(기록·완료) | requested(이체요청 전송) | failed(이체실패, 재시도 가능).
        db.run(`ALTER TABLE payouts ADD COLUMN provider TEXT DEFAULT 'mock'`, () => {});
        db.run(`ALTER TABLE payouts ADD COLUMN transfer_ref TEXT`, () => {});
        db.run(`ALTER TABLE payouts ADD COLUMN fail_reason TEXT`, () => {});
        // 🏷 실패 '유형코드'(_FIRM_FAIL 키) — 재시도 가능/불가 판정과 운영자 안내문구 매핑용. 메시지(fail_reason)와 분리 보관.
        db.run(`ALTER TABLE payouts ADD COLUMN fail_code TEXT`, () => {});
        // 🔁 [정기결제] 빌링키 보관 — 🔐 billKey는 카드 토큰과 동급 민감정보: 서버에만 저장, 클라이언트엔 마스킹카드만 노출.
        db.run(`CREATE TABLE IF NOT EXISTS billing_keys (id INTEGER PRIMARY KEY AUTOINCREMENT, owner TEXT, billKey TEXT, issuerName TEXT, issuerCode TEXT, cardMaskNo TEXT, payMethodTypeCode TEXT, label TEXT, status TEXT DEFAULT 'active', created_at TEXT, updated_at TEXT)`, () => {});
        // 🔁 [정기결제 구독] 빌키 기반 자동 반복청구 스케줄. intervalType: monthly|weekly|daily, nextChargeAt(ISO) 도래 시 크론이 청구. status: active|paused|canceled|failed.
        db.run(`CREATE TABLE IF NOT EXISTS subscriptions (id INTEGER PRIMARY KEY AUTOINCREMENT, owner TEXT, billingId INTEGER, seller TEXT, amount INTEGER, goodsName TEXT, intervalType TEXT DEFAULT 'monthly', intervalCount INTEGER DEFAULT 1, nextChargeAt TEXT, status TEXT DEFAULT 'active', failCount INTEGER DEFAULT 0, lastChargedAt TEXT, lastPgCno TEXT, label TEXT, created_at TEXT, updated_at TEXT)`, () => {});
        db.run(`ALTER TABLE subscriptions ADD COLUMN kind TEXT DEFAULT 'generic'`, () => {});   // 🔁 구독 종류: generic | backup(클라우드저장소)
        db.run(`ALTER TABLE subscriptions ADD COLUMN capacity_gb INTEGER DEFAULT 0`, () => {});   // ☁️ 클라우드저장소 구독 용량(GB)
        db.run(`ALTER TABLE subscriptions ADD COLUMN cancel_at TEXT`, () => {});   // 🗓 해지 예정일(이 날까지 이용, 이후 만료 · 월할 유지)
        db.run(`ALTER TABLE subscriptions ADD COLUMN consent_at TEXT`, () => {});   // ✅ 정기결제 동의 시각(감사 로그)
        // 💳 [KICC PG 대비] 결제 세션 상태 추적(멱등·재조회·정산 대사용). 리다이렉트/결제창 비동기 흐름의 단일 진실원천.
        //   status: requested(결제요청·창오픈) → authorized(승인토큰 수신) → approved(최종승인/매입) → failed | canceled | expired
        db.run(`CREATE TABLE IF NOT EXISTS pg_payments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            provider TEXT DEFAULT 'mock',        -- mock | kicc
            mode TEXT DEFAULT 'mock',            -- mock | test | live
            moid TEXT UNIQUE,                    -- 가맹점 주문번호(멱등 키). 우리 생성.
            orderId INTEGER,                     -- product_orders.id (없을 수 있음: 즉시결제)
            buyer TEXT, seller TEXT,
            amount INTEGER DEFAULT 0,
            currency TEXT DEFAULT 'KRW',
            status TEXT DEFAULT 'requested',
            tid TEXT,                            -- PG 거래 고유번호(취소용)
            approvalNo TEXT,                     -- 카드 승인번호
            pay_method TEXT DEFAULT 'card',
            fail_reason TEXT,
            own_mid TEXT, purpose TEXT, cancels TEXT,   -- 가맹점 MID로 낸 결제 / 시험 결제 / 취소 내역 JSON
            raw TEXT,                            -- PG 원응답 JSON(감사·대사)
            created_at TEXT, updated_at TEXT, approved_at TEXT, canceled_at TEXT
        )`, () => {});

        for (const c of ['own_mid','purpose','cancels']) db.run(`ALTER TABLE pg_payments ADD COLUMN ${c} TEXT`, () => {});
        db.run(`ALTER TABLE product_orders ADD COLUMN own_mid TEXT`, () => {});   // 가맹점 MID로 낸 주문(대금은 KICC가 가맹점에 바로 입금)
        db.run(`ALTER TABLE transactions ADD COLUMN own_mid TEXT`, () => {}); db.run(`ALTER TABLE transactions ADD COLUMN pg_moid TEXT`, () => {});
        db.run(`CREATE TABLE IF NOT EXISTS merchant_pay (mid TEXT PRIMARY KEY, user TEXT, src TEXT, key_enc TEXT, ok_mode TEXT, ok_at TEXT, ok_by TEXT, test_at TEXT, test_err TEXT, updated_at TEXT, updated_by TEXT)`, () => {});   // key_enc=암호문
        // 🚀 [v8+] 전역 설정 (Admin 권한 비밀번호 등) — 초기값 'mars'
        db.run(`CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT)`, () => {
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('admin_password', 'mars')`, () => {});
            // 🔐 관리자 계정 허용목록(쉼표구분 로그인ID) — 예전 공유 비밀번호 'mars' 백도어를 대체하는 신원 기반 권한. 기본: 소유자 계정.
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('admin_users', 'hi840508')`, () => {});
            // 🗂 오픈 카테고리(가입 업체유형·상점 카테고리 노출 목록) — 기본: 치과 병의원 + 치과 기공소만. 관리자가 확장 가능.
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('open_categories', 'dental_clinic,dental_lab')`, () => {});
            // 💳 [PG] 카드결제 모드 — 기본 mock(4자리 비번이면 승인). 실 PG 계약 후 'live'로 전환하면 _pgAuthorize의 live 분기만 구현하면 됨.
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('pg_mode', 'mock')`, () => {});
            // 💳 [KICC PG 대비] PG사 선택 + 모드 + 가맹점ID. ⚠ 비밀키(라이선스키/서명키)는 settings가 아니라 반드시 환경변수(KICC_LICENSE_KEY)로만 보관.
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('pg_provider', 'mock')`, () => {});   // mock | kicc
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('kicc_mode', 'test')`, () => {});    // test | live
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('kicc_mid', '')`, () => {});         // KICC 상점(가맹점) ID
            // 📧 [KICC 가맹점 심사 자동메일] 신규 가입 회원 심사 PDF를 설정 이메일로 주기 발송. ⚠ 앱 비밀번호는 env(KICC_MAIL_PASS) 우선, 없으면 아래 설정값(런타임 DB에만 저장).
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('kicc_mail_enabled', '0')`, () => {});       // 0|1 자동발송 on/off
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('kicc_mail_interval_min', '60')`, () => {});// 발송 주기(분) — 기본 60분(1시간)
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('kicc_mail_to', '')`, () => {});            // 수신: KICC 심사 담당 이메일
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('kicc_mail_from', '')`, () => {});          // 발신 Gmail 주소
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('kicc_mail_pass', '')`, () => {});          // 발신 앱 비밀번호(env KICC_MAIL_PASS 우선)
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('kicc_mail_host', 'smtp.gmail.com')`, () => {});
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('kicc_mail_port', '465')`, () => {});
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('kicc_mail_last_sent', '')`, () => {});     // 마지막 발송 시각(ISO)
            // 💸 [정산 자동지급] 정산예정일 도래 시 판매자 등록계좌로 자동 지급할지 여부 — ⚠ 기본 OFF('0'). 관리자가 켜야 자동 집행.
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('auto_payout_enabled', '0')`, () => {});
            // 🏦 [펌뱅킹/오픈뱅킹] 실 계좌이체 공급자 — mock(기록만) | openbanking(금결원 오픈뱅킹) | firmbanking(은행 펌뱅킹). 기본 mock.
            //    ⚠ 인증키/시크릿(client_secret, 공동인증서, 이체비밀번호 등)은 settings 금지 — 반드시 환경변수로만 보관.
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('bank_provider', 'mock')`, () => {});
            // 💳 [허용 카드사] 결제·카드등록 가능한 카드사(쉼표구분 키워드). 기본 '신한'만. 비우면 전체 허용. (관리자 옵션)
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('allowed_card_issuers', '신한')`, () => {});
            // ☁️ 클라우드 미러 백업 서비스 on/off — 기본 '0'(중지). 관리자 화면에서 켜고 끈다.
            //    중지 중에는 새 백업(켜기·업로드)만 막고, 이미 올라간 파일의 목록·복원은 계속 허용한다
            //    (회원이 이미 맡긴 데이터를 못 꺼내는 상태를 만들지 않기 위함).
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('mirror_enabled', '0')`, () => {});
            // ☁️🔁 [주/전체 폴더 자동 클라우드 동기화] 기본 '1'(전원 ON). 연결된 모든 폴더를 무료 100MB 내 자동 백업,
            //    초과 시 결제 안내. 관리자 킬스위치(settings 'auto_sync_enabled'). mirror_enabled(수동 미러)와 독립.
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('auto_sync_enabled', '1')`, () => {});
            // ☁️ [공유폴더 백업 구독] 월 구독료(원). 관리자 변경 가능.
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('backup_sub_price', '9900')`, () => {});
            // ☁️ [클라우드저장소] GB당 월요금(원). 기본 50원/GB(=100GB 5,000원). 관리자 변경 가능.
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('cloud_gb_price', '50')`, () => {});
            db.run(`UPDATE settings SET value='50' WHERE key='cloud_gb_price' AND value='25'`, () => {});   // 기존 기본값(25) → 50 상향(관리자 지정값은 25가 아니면 유지)
        });

        // 🧾 전자세금계산서 이력 + 정산 기본 변수(모두 settings로 변경 가능): VAT율 10%, 결제수수료율 2.7%, SW 월사용료 10000원
        db.run(`CREATE TABLE IF NOT EXISTS tax_invoices (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            transactionId INTEGER,
            seller TEXT, buyer TEXT, invoiceNo TEXT,
            issueStatus TEXT DEFAULT 'draft', ntsStatus TEXT DEFAULT 'not_sent',
            supplierBizNo TEXT, supplierName TEXT, recipientBizNo TEXT, recipientName TEXT,
            supplyAmount INTEGER DEFAULT 0, taxAmount INTEGER DEFAULT 0, totalAmount INTEGER DEFAULT 0,
            invoiceType TEXT DEFAULT 'commission', batchMonth TEXT,
            payload TEXT, paxbillResponse TEXT, created_at TEXT, updated_at TEXT
        )`, () => {
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('tax_vat_rate', '10')`, () => {});
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('tax_fee_rate', '2.7')`, () => {});   // 💰 수수료율 2.7%(+VAT 10%=총 2.97%)
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('tax_pay_fee_rate', '2.7')`, () => {});
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('tax_sw_fee', '10000')`, () => {});
            // 💰 [정산] 제5조: Alpha K 거래 수수료 총 2.7%(VAT 별도) = 카드결제 2.4% + 거래 0.3%. 결제수수료=두 율의 합, 지급액=매출−결제수수료.
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('tax_card_fee_rate', '2.4')`, () => {});
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('tax_txn_fee_rate', '0.3')`, () => {});
            db.run(`UPDATE settings SET value='0.3' WHERE key='tax_txn_fee_rate' AND value='0.6'`, () => {});   // 기존(3.0%) DB → 제5조 2.7% 마이그레이션
            db.run(`INSERT OR IGNORE INTO settings (key, value) VALUES ('tax_supplier', '')`, () => {});   // 공급자(플랫폼) 정보 JSON — 마지막 입력값 자동 저장
        });
        // 🔐 로그인 세션(토큰) — 자금/민감 엔드포인트의 신원을 요청 본문이 아닌 서버 세션으로 판정
        db.run(`CREATE TABLE IF NOT EXISTS sessions (token TEXT PRIMARY KEY, name TEXT, created INTEGER)`, () => {
            // 🔐 'kind' 구분: 'web'(기본, 단일세션 대상) vs 'device'(앱 전용 상주 토큰, 단일세션 예외). 기존 컬럼 있으면 무시.
            db.run(`ALTER TABLE sessions ADD COLUMN kind TEXT DEFAULT 'web'`, () => {
                db.all(`SELECT token, name, created, kind FROM sessions`, [], (e, rows) => { (rows || []).forEach(r => SESSIONS.set(r.token, { name: r.name, created: r.created, kind: r.kind || 'web' })); });
            });
        });
        // 🔔 웹 푸시 구독 저장(카톡식 알림) — endpoint 당 1행, 사용자별 다기기 허용
        db.run(`CREATE TABLE IF NOT EXISTS push_subs (endpoint TEXT PRIMARY KEY, userName TEXT, sub TEXT, created TEXT)`);
        db.run(`ALTER TABLE push_subs ADD COLUMN isApp INTEGER DEFAULT 0`, () => {});   // 🔔 앱(설치형) WebView 구독 표시 — 발송 제외용(앱은 네이티브 알림 사용)
        // 🔔 네이티브 앱(Alpha K) FCM 토큰 — token 당 1행, 사용자별 다기기 허용
        db.run(`CREATE TABLE IF NOT EXISTS fcm_tokens (token TEXT PRIMARY KEY, userName TEXT, platform TEXT, updated TEXT)`);
        // 💬 카톡식 읽음표시: 방·사용자별 마지막으로 읽은 메시지 id
        db.run(`CREATE TABLE IF NOT EXISTS chat_reads (roomId TEXT, userName TEXT, lastReadId INTEGER, PRIMARY KEY(roomId, userName))`);
    });
}
initTables();
setTimeout(loadAdminUsers, 500);   // 부팅 후 admin_users 설정 반영(기본 '이재준')

// 💬 주문 대화방(room_ord_<orderId>)은 id로 참가자를 파싱할 수 없으므로 chat_rooms에서 buyer/seller를 캐시(소켓 스코프 전송용).
const ORDER_ROOMS = new Map();
function _setOrderRoom(roomId, buyer, seller) { if (roomId && String(roomId).startsWith('room_ord_')) ORDER_ROOMS.set(String(roomId), { buyer, seller }); }
function _loadOrderRooms() { db.all(`SELECT roomId, buyer, seller FROM chat_rooms WHERE roomId LIKE 'room_ord_%'`, [], (e, rows) => { (rows || []).forEach(r => { if (r.roomId) ORDER_ROOMS.set(r.roomId, { buyer: r.buyer, seller: r.seller }); }); }); }
setTimeout(_loadOrderRooms, 600);

// 🦷 [기공소 백필] 기능 추가 전 생성된 기공소 상점에도 '의뢰서 작성' 기본 상품 + 수가 시드 보장(부팅 1회, 멱등).
function _backfillLabStores() {
    db.all(`SELECT id, owner, rx_items FROM stores WHERE category = 'dental_lab'`, [], (e, stores) => {
        if (e || !stores) return;
        stores.forEach(s => {
            if (!s.rx_items) { try { db.run(`UPDATE stores SET rx_items = ? WHERE id = ?`, [JSON.stringify(_defaultRxItems()), s.id], () => {}); } catch (_) {} }
            db.get(`SELECT id FROM products WHERE storeId = ? AND rx_form = 1 LIMIT 1`, [s.id], (e2, prod) => {
                if (prod) return;   // 이미 있음 → 중복 생성 방지
                db.run(`INSERT INTO products (id, storeId, type, name, description, price_stream, price_original, seller, rx_form) VALUES (?, ?, 'html_enc', ?, ?, 0, 0, ?, 1)`,
                    ['PRD_RX_' + s.id, s.id, '의뢰서 작성 (간편/상세)', '치과 기공 의뢰서를 작성하여 주문합니다. 상세 의뢰서는 취급 품목 수가로 금액이 자동 산정됩니다.', s.owner || ''], () => {});
            });
        });
        console.log('[기공소 백필] dental_lab 상점 ' + stores.length + '곳 의뢰서 상품·수가 점검');
    });
}
setTimeout(_backfillLabStores, 1500);

// 🔐 세션 토큰: 로그인 시 발급, 이후 x-auth-token 헤더로 서버가 사용자 판정(본문 신원 위조 차단)
const SESSIONS = new Map();   // token -> { name }
function issueToken(name, kind) {
    const token = crypto.randomBytes(24).toString('hex');
    const created = Date.now();
    const k = (kind === 'device') ? 'device' : 'web';   // 🔐 'device'=앱 전용 상주 토큰(단일세션 예외), 그 외 'web'
    SESSIONS.set(token, { name, created, kind: k });
    db.run(`INSERT INTO sessions (token, name, created, kind) VALUES (?, ?, ?, ?)`, [token, name, created, k], () => {});
    return token;
}
function revokeToken(token) { if (token) { SESSIONS.delete(String(token)); db.run(`DELETE FROM sessions WHERE token = ?`, [String(token)], () => {}); } }
// 🔐 단일 세션(마지막 로그인 우선) — '자격증명으로 새로 로그인'할 때만 호출.
//   같은 계정의 다른 토큰을 모두 무효화하고, 해당 소켓들에 force_logout을 보내 로그아웃시킨다.
//   ※ 토큰 재사용(auth/ping 재진입)에서는 호출하지 않으므로 알림 클릭·재진입에 의한 연쇄 로그아웃은 발생하지 않는다.
//   ※ 원격제어 에이전트 장기토큰(issueToken@agent)은 호출하지 않아 영향 없음.
function _enforceSingleSession(name, keepToken) {
    try {
        const keep = String(keepToken || '');
        // 1) 같은 사용자의 다른 토큰 revoke(메모리+DB)
        const kill = [];
        // 🔐 'device'(앱 전용 상주) 토큰은 단일세션에서 제외 → 브라우저 로그인해도 앱 세션은 유지(웹·앱 동시 로그인 → 환자리스트 통일)
        SESSIONS.forEach((v, tok) => { if (v && v.name === name && String(tok) !== keep && v.kind !== 'device') kill.push(tok); });
        kill.forEach(tok => SESSIONS.delete(tok));
        if (kill.length) db.run(`DELETE FROM sessions WHERE name=? AND token<>? AND (kind IS NULL OR kind<>'device')`, [name, keep], () => {});
        // 2) 해당 사용자의 소켓 중 keep 토큰이 아닌 것 → force_logout 후 끊기
        try {
            io.sockets.sockets.forEach(sk => {
                try {
                    if (sk.data && sk.data.user === name) {
                        const tk = sk.handshake && sk.handshake.auth && sk.handshake.auth.token;
                        if (String(tk || '') !== keep) {
                            // 🔐 앱 전용 기기세션(device)이면 강제 로그아웃 제외 — 소켓 유지
                            const _k = (SESSIONS.get(String(tk || '')) || {}).kind;
                            if (_k === 'device') return;
                            sk.emit('force_logout', { reason: '다른 기기 또는 브라우저에서 로그인되어 이 세션은 로그아웃되었습니다.' });
                            setTimeout(() => { try { sk.disconnect(true); } catch (_) {} }, 600);
                        }
                    }
                } catch (_) {}
            });
        } catch (_) {}
    } catch (_) {}
}
// 🔐 세션 유효기간 30일(길게 — 전원 로그아웃 방지). TTL 초과 세션은 무효화(created 없는 레거시 세션은 통과).
const SESSION_TTL_MS = 30 * 24 * 60 * 60 * 1000;
function authUser(req) {
    const t = req.headers['x-auth-token'] || (req.body && req.body._token) || (req.query && req.query._token);
    if (!t) return null;
    const s = SESSIONS.get(String(t));
    if (!s) return null;
    if (s.created && (Date.now() - Number(s.created)) > SESSION_TTL_MS) { revokeToken(String(t)); return null; }
    return s.name;
}
// 🔐 세션 유효성 핑 — 클라가 주기적으로 호출. 토큰이 무효(다른 기기 로그인으로 revoke)면 401 → 클라가 자동 로그아웃.
app.get('/api/auth/ping', (req, res) => { const me = authUser(req); if (!me) return res.status(401).json({ ok: false }); res.json({ ok: true, name: me, isAdmin: isAdminName(me) }); });
// 🔐 앱 전용 '기기 세션(device)' 발급 — 유효 로그인 상태(현재 토큰)에서만 호출. 반환 토큰은 단일세션(브라우저 로그인)에 영향받지 않는 상주 토큰.
//    앱이 이 토큰을 메인프로세스에 영속 저장하고 이후 x-auth-token으로 사용 → 웹에 로그인해도 앱은 같은 계정 유지 → 환자리스트 통일.
app.post('/api/auth/device-token', (req, res) => {
    const me = authUser(req); if (!me) return res.status(401).json({ error: '로그인이 필요합니다.' });
    try { const token = issueToken(me, 'device'); res.json({ ok: true, token, name: me }); }
    catch (e) { res.status(500).json({ error: (e && e.message) || 'device-token 발급 실패' }); }
});
// 자금/민감 엔드포인트 가드: 로그인 필수 + acting user 반환. bodyNameField가 있으면 본문 신원과 토큰 신원 불일치 시 거부.
function requireUser(req, res) {
    const me = authUser(req);
    if (!me) { res.status(401).json({ error: '로그인이 필요합니다. (세션 만료 시 다시 로그인)' }); return null; }
    return me;
}
// 🔐 GET 소유자 스코프 가드: 로그인 필수 + path 주체(subject)가 본인이거나 관리자만. 아니면 403.
function requireSelfOrAdmin(req, res, subject) {
    const me = requireUser(req, res); if (!me) return null;
    if (me !== subject && !isAdminName(me)) { res.status(403).json({ error: '본인 정보만 조회할 수 있습니다.' }); return null; }
    return me;
}
// 📅 정산 귀속월(KST 기준 YYYY-MM). UTC toISOString은 00~09시 KST에 전월로 잘못 귀속되므로 +9h 보정.
function _kstMonth() { return new Date(Date.now() + 9 * 3600 * 1000).toISOString().slice(0, 7); }

// 🔐 간단 인메모리 레이트리미터(의존성 없음). key = route|ip|account. 실패 누적이 limit 이상이면 429(백오프 안내). 성공 시 리셋.
const RATE_BUCKETS = new Map();   // key -> { count, first }
const RATE_WINDOW_MS = 10 * 60 * 1000;   // 10분 윈도우
function _clientIp(req) {
    const xf = req.headers['x-forwarded-for'];
    if (xf) return String(xf).split(',')[0].trim();
    return req.ip || (req.socket && req.socket.remoteAddress) || 'unknown';
}
function _rateKey(req, route) { return route + '|' + _clientIp(req) + '|' + String((req.body && req.body.name) || ''); }
// 차단 검사: 초과 시 429 응답 후 true. 통과면 false.
function rateLimitHit(req, res, route, limit) {
    const key = _rateKey(req, route); const now = Date.now();
    let b = RATE_BUCKETS.get(key);
    if (b && (now - b.first) > RATE_WINDOW_MS) { RATE_BUCKETS.delete(key); b = null; }
    if (b && b.count >= limit) {
        const waitMin = Math.max(1, Math.ceil((RATE_WINDOW_MS - (now - b.first)) / 60000));
        res.status(429).json({ error: `보안을 위해 시도가 일시 차단되었습니다. 약 ${waitMin}분 후 다시 시도해 주세요.` });
        return true;
    }
    return false;
}
function rateLimitFail(req, route) {
    const key = _rateKey(req, route); const now = Date.now();
    let b = RATE_BUCKETS.get(key);
    if (!b || (now - b.first) > RATE_WINDOW_MS) b = { count: 0, first: now };
    b.count++; RATE_BUCKETS.set(key, b);
}
function rateLimitReset(req, route) { RATE_BUCKETS.delete(_rateKey(req, route)); }

// 🔐 관리자 신원(세션 토큰 기반). ⛔ 예전 'mars' 공유 비밀번호 백도어 폐지 — settings.admin_users(쉼표구분, 기본 '이재준')에 속한 로그인 사용자만 관리자.
let ADMIN_USERS = new Set(['hi840508']);
function loadAdminUsers() {
    db.get(`SELECT value FROM settings WHERE key='admin_users'`, [], (e, row) => {
        if (row && row.value) ADMIN_USERS = new Set(String(row.value).split(',').map(s => s.trim()).filter(Boolean));
    });
}
function isAdminName(name) { return !!name && ADMIN_USERS.has(name); }

// 💳 ============================================================================================
// [PG 카드결제 심(seam)] — 실 PG(아임포트/토스/나이스페이 등) 연동 시 이 함수 + settings.pg_mode 만 손대면 됨.
//  개념: '카드 결제'는 외부 카드에서 자금이 나오므로 구매자 지갑은 차감하지 않고, 수취인(판매자/Admin)에게만 입금(PG 승인 성공 시).
//  현재 mock: 카드 비밀번호 4자리(아무 4자리)면 승인 성공. (팍스빌 mock 패턴과 동일한 어댑터 구조)
let PG_MODE = 'mock';         // mock | live (레거시 스위치)
let PG_PROVIDER = 'mock';     // mock | kicc
let KICC_MODE = 'test';       // test | live
let KICC_MID = '';
let KICC_OWN = false;   // 가맹점마다 자기 MID로 결제(기본 꺼짐)
let KICC_API_BASE_CFG = '';
let AUTO_PAYOUT_ENABLED = false;   // 💸 정산 자동지급 ON/OFF (기본 OFF)
let BANK_PROVIDER = 'mock';        // 🏦 mock | openbanking | firmbanking
let ALLOWED_CARD_ISSUERS = '신한'; // 💳 허용 카드사(쉼표). 빈 문자열이면 전체 허용.
let KICC_DISPLAY_MODE = 'auto';    // 🪟 결제창 표시방식: auto | iframe | redirect | popup
function loadPgMode() {
    db.all(`SELECT key,value FROM settings WHERE key IN ('pg_mode','pg_provider','kicc_mode','kicc_mid','kicc_api_base','auto_payout_enabled','bank_provider','allowed_card_issuers','kicc_display_mode','kicc_own')`, [], (e, rows) => {
        const m = {}; (rows || []).forEach(r => m[r.key] = r.value);
        if (m.pg_mode) PG_MODE = String(m.pg_mode).trim() || 'mock';
        if (m.pg_provider) PG_PROVIDER = String(m.pg_provider).trim() || 'mock';
        if (m.kicc_mode) KICC_MODE = String(m.kicc_mode).trim() || 'test';
        KICC_MID = String(m.kicc_mid || '').trim(); KICC_OWN = m.kicc_own === '1';
        KICC_API_BASE_CFG = String(m.kicc_api_base || '').trim();
        AUTO_PAYOUT_ENABLED = String(m.auto_payout_enabled || '0').trim() === '1';
        if (m.bank_provider) BANK_PROVIDER = String(m.bank_provider).trim() || 'mock';
        if (m.allowed_card_issuers !== undefined) ALLOWED_CARD_ISSUERS = String(m.allowed_card_issuers || '').trim();
        if (m.kicc_display_mode) KICC_DISPLAY_MODE = String(m.kicc_display_mode).trim() || 'auto';
    });
}
setTimeout(loadPgMode, 500);
// 🔐 PG 비밀키/해시키는 절대 DB/클라이언트에 두지 않는다. 환경변수로만 주입.
function _kiccLicenseKey() { return process.env.KICC_LICENSE_KEY || ''; }   // (취소 msgAuthValue 등 무결성 해시용)
// 🌐 KICC(이지페이 v9) API 도메인 — 환경변수 > 설정 > 모드별 기본. ⚠ 실제 도메인은 KICC 발급 매뉴얼로 최종 확인.
function _kiccApiBase() {
    if (process.env.KICC_API_BASE) return process.env.KICC_API_BASE.replace(/\/+$/, '');
    if (KICC_API_BASE_CFG) return KICC_API_BASE_CFG.replace(/\/+$/, '');
    return KICC_MODE === 'live' ? 'https://pgapi.easypay.co.kr' : 'https://testpgapi.easypay.co.kr';
}
// 🆔 가맹점 주문/거래번호(멱등 키) — 재시도/중복 리다이렉트에도 한 번만 승인되게 하는 단일 키.
function _pgMoid(orderId) { return 'AK' + (orderId ? ('O' + orderId) : '') + '-' + Date.now().toString(36) + '-' + crypto.randomBytes(3).toString('hex'); }
function _yyyymmdd() { const d = new Date(Date.now() + 9 * 3600 * 1000); return d.toISOString().slice(0, 10).replace(/-/g, ''); }
// 🔤 KICC 금지 특수문자 제거(' " < > \ ; | & 줄바꿈) + 길이 제한. goodsName/reviseMessage 등 자유입력 필드에 적용.
function _kiccSafe(s, max, fallback) {
    // KICC 금지문자(' " < > \ ; | & 줄바꿈 탭) + 이모지(4바이트/기호) 제거 — 규격: special-character 가이드.
    s = String(s == null ? '' : s)
        .replace(/[\uD800-\uDFFF]/g, '')                       // 4바이트(이모지 서로게이트) 제거
        .replace(/[←-⇿⌀-➿⬀-⯿︀-️‍⃣]/g, '')  // 기호·화살표·이모지 변형선택자
        .replace(/['"<>\\;|&\r\n\t]/g, ' ')
        .replace(/\s+/g, ' ').trim();
    if (max && s.length > max) s = s.slice(0, max);
    return s || (fallback || '');
}
// 🧪 시뮬레이터 모드 — KICC 자격증명 없이 전체 흐름(결제창→복귀→승인→주문확정)을 로컬에서 재현. kicc_mode='sim' 또는 kicc_mid가 'SIM'으로 시작.
function _kiccIsSim() { return KICC_MODE === 'sim' || /^SIM/i.test(KICC_MID); }
// 🪟 결제창 표시방식(실효값) — auto: 시뮬=iframe(로컬 결제창), 실 KICC=redirect(결제창 X-Frame-Options로 iframe 차단 가능). iframe|redirect|popup 은 관리자 강제값.
function _kiccDisplayModeEffective() {
    const m = String(KICC_DISPLAY_MODE || 'auto').trim().toLowerCase();
    if (m === 'iframe' || m === 'redirect' || m === 'popup') return m;
    return _kiccIsSim() ? 'iframe' : 'redirect';   // auto
}
// 💳 허용 카드사 검증 — ALLOWED_CARD_ISSUERS 비면 전체 허용, 아니면 발급사명이 허용 키워드 중 하나를 포함해야 함.
function _cardIssuerAllowed(issuerName) {
    const allow = String(ALLOWED_CARD_ISSUERS || '').split(',').map(s => s.trim()).filter(Boolean);
    if (!allow.length) return true;
    const n = String(issuerName || '').toLowerCase();
    return allow.some(k => n.indexOf(k.toLowerCase()) >= 0);
}
function _allowedIssuersLabel() { const a = String(ALLOWED_CARD_ISSUERS || '').split(',').map(s => s.trim()).filter(Boolean); return a.length ? a.join('·') + '카드' : ''; }

// ── [PG 어댑터 seam] ─────────────────────────────────────────────────────────
//  mock(현행 기본): 서버측 4자리 비번 즉시 승인(_pgAuthorize).
//  KICC(이지페이 v9): '결제창(리다이렉트)' 비동기 2단계 — ①거래등록(webpay)→authPageUrl→결제창→returnUrl(authorizationId)→②승인(approval).
//    카드 원문(번호/비번)은 우리 서버가 절대 만지지 않음(PCI). 서명: 등록/승인은 mallId+IP 기반(해시 불요), 취소는 msgAuthValue 필요.
function _pgAuthorize({ payer, amount, method, cardPw }) {
    if (method !== 'card') return { ok: false, error: '카드 결제가 아닙니다.' };
    if (PG_PROVIDER === 'kicc') {
        return { ok: false, redirectRequired: true, error: 'KICC 결제는 결제창(리다이렉트) 흐름이 필요합니다. /api/pg/prepare → 결제창 → /api/pg/approve 를 사용하세요.' };
    }
    if (PG_MODE !== 'live') {
        if (!/^\d{4}$/.test(String(cardPw == null ? '' : cardPw))) return { ok: false, error: '카드 비밀번호(4자리)를 확인하세요.' };
        return { ok: true, mock: true, approvalNo: 'PGMOCK-' + Date.now(), method: 'card' };
    }
    return { ok: false, error: '실 PG(pg_mode=live) 연동이 아직 설정되지 않았습니다.' };
}
// 공통 JSON POST (Node18+ 전역 fetch, 20초 타임아웃)
async function _kiccPost(pathUrl, body) {
    const url = _kiccApiBase() + pathUrl;
    const ctrl = new AbortController(); const t = setTimeout(() => ctrl.abort(), 20000);
    try {
        const r = await fetch(url, { method: 'POST', headers: { 'Content-Type': 'application/json; charset=utf-8' }, body: JSON.stringify(body), signal: ctrl.signal });
        const text = await r.text(); let j = {}; try { j = JSON.parse(text); } catch (_) {}
        return { httpOk: r.ok, status: r.status, data: j, raw: text };
    } catch (e) { const aborted = (e && (e.name === 'AbortError')); return { httpOk: false, timeout: aborted, error: aborted ? '응답 시간 초과' : ((e && e.message) || 'network') }; }
    finally { clearTimeout(t); }
}
// 🏦 거래조회(상태조회) — 승인 타임아웃 등 '모호 상태'에서 실제 결과를 재확인(망취소 판단 근거). 규격: POST /api/trades/retrieveTransaction, 전일~당일만.
async function _pgKiccInquiry({ shopTransactionId, transactionDate, acct }) {
    if (_kiccIsSim()) return { ok: true, found: false, raw: { sim: true } };
    if (!acct && !KICC_MID) return { ok: false, error: 'KICC 미설정.' };
    const body = { mallId: acct ? acct.mid : KICC_MID, shopTransactionId, transactionDate: transactionDate || _yyyymmdd() };   // msgAuthValue 불필요
    const r = await _kiccPost('/api/trades/retrieveTransaction', body);
    if (!r.httpOk || !r.data) return { ok: false, error: r.error || '거래조회 실패', raw: r.data };
    return { ok: true, found: (r.data.resCd === '0000'), pgCno: r.data.pgCno, amount: Number(r.data.amount) || 0, status: r.data.statusCode || '', raw: r.data };
}
// 🏦 망취소(Net-Cancel) — 승인요청이 타임아웃/불명확할 때, 거래조회로 승인여부 확인 후 승인됐다면 즉시 취소(중복과금 방지). PG 심사 필수.
async function _pgKiccNetCancel({ shopTransactionId, transactionDate, reason, acct }) {
    try {
        const q = await _pgKiccInquiry({ shopTransactionId, transactionDate, acct });
        if (!q.ok || !q.found || !q.pgCno) return { ok: false, needManual: true, error: '거래조회 불가 — 수기 확인 필요' };
        const c = await _pgKiccCancel({ shopTransactionId: shopTransactionId + 'NC', pgCno: q.pgCno, amount: 0, reason: reason || '망취소', acct });
        return c.ok ? { ok: true, canceled: true, pgCno: q.pgCno } : { ok: false, needManual: true, error: c.error };
    } catch (e) { return { ok: false, needManual: true, error: (e && e.message) || 'net-cancel 오류' }; }
}
// 🏦 ① 거래등록(webpay) → authPageUrl. payMethodTypeCode: '00'=일반, '81'=정기결제(빌링키) 인증.
async function _pgKiccRegister({ shopOrderNo, amount, returnUrl, goodsName, deviceType, payMethodTypeCode, acct }) {
    if (_kiccIsSim()) {   // 🧪 시뮬레이터: 우리 서버의 가짜 결제창 URL 반환
        const q = new URLSearchParams({ moid: shopOrderNo, amount: String(amount || 0), g: goodsName || '결제', pm: payMethodTypeCode || '00' });
        return { ok: true, authPageUrl: PG_PUBLIC_BASE + '/api/pg/kicc/sim?' + q.toString(), sim: true, raw: { sim: true } };
    }
    if (!acct && !KICC_MID) return { ok: false, error: 'KICC 미설정(kicc_mid).' };
    const body = {
        mallId: acct ? acct.mid : KICC_MID, shopOrderNo, amount: Number(amount),
        payMethodTypeCode: (payMethodTypeCode || '00'), currency: '00', clientTypeCode: '00',
        returnUrl, deviceTypeCode: (deviceType === 'mobile' ? 'mobile' : 'pc'),
        orderInfo: { goodsName: _kiccSafe(goodsName, 100, '결제') }   // 금지특수문자 제거
    };
    const r = await _kiccPost('/api/ep9/trades/webpay', body);
    if (!r.httpOk || !r.data || r.data.resCd !== '0000') return { ok: false, error: (r.data && r.data.resMsg) || r.error || ('거래등록 실패(' + (r.status || '') + ')'), raw: r.data };
    return { ok: true, authPageUrl: r.data.authPageUrl, raw: r.data };
}
// 🏦 ② 승인요청(approval) — returnUrl에서 받은 authorizationId로 매입 확정(멱등: shopTransactionId).
async function _pgKiccApprove({ shopTransactionId, authorizationId, shopOrderNo, acct }) {
    if (_kiccIsSim()) {   // 🧪 시뮬레이터: authorizationId='SIM~<moid>~<amount>~<last4>' 에서 금액·카드끝4자리 복원
        const parts = String(authorizationId || '').split('~'); const amt = Number(parts[2]) || 0; const last4 = /^\d{4}$/.test(parts[3] || '') ? parts[3] : '0000';
        return { ok: true, pgCno: 'SIMTID' + Date.now(), amount: amt, approvalNo: 'SIM' + Math.floor(Math.random() * 1e6), payMethodTypeCode: '00', cardNo: '**** **** **** ' + last4, issuerName: '신한카드', raw: { sim: true } };
    }
    if (!acct && !KICC_MID) return { ok: false, error: 'KICC 미설정.' };
    const body = { mallId: acct ? acct.mid : KICC_MID, shopTransactionId, authorizationId, shopOrderNo, approvalReqDate: _yyyymmdd() };
    const r = await _kiccPost('/api/ep9/trades/approval', body);
    if (!r.httpOk || !r.data || r.data.resCd !== '0000') return { ok: false, timeout: !(r.data && r.data.resCd), error: (r.data && r.data.resMsg) || r.error || '승인 실패', raw: r.data };
    const pi = r.data.paymentInfo || {}, ci = pi.cardInfo || {};
    // 🔐 응답 무결성 검증: msgAuthValue = HmacSHA256(pgCno + "|" + amount + "|" + transactionDate), 해시키=KICC_LICENSE_KEY.
    //   ⚠ 인코딩(hex/base64)이 규격에 미명시 → 둘 다 비교, 불일치 시 경고만(결제는 진행). 규격 확인 후 strict 차단으로 승격.
    const key = acct ? acct.key : _kiccLicenseKey();
    if (key && r.data.msgAuthValue && r.data.transactionDate) {
        try {
            const msg = `${r.data.pgCno}|${r.data.amount}|${r.data.transactionDate}`;
            const hex = crypto.createHmac('sha256', key).update(msg).digest('hex');
            const b64 = crypto.createHmac('sha256', key).update(msg).digest('base64');
            if (String(r.data.msgAuthValue) !== hex && String(r.data.msgAuthValue) !== b64) console.warn('[KICC] 승인응답 msgAuthValue 불일치(인코딩 규격 확인 필요) moid=', shopOrderNo);
        } catch (_) {}
    }
    const approvalNo = pi.approvalNo || ci.approvalNo || '';   // 규격: 승인번호는 paymentInfo.approvalNo (cardInfo 아님)
    return { ok: true, pgCno: r.data.pgCno, amount: Number(r.data.amount) || 0, approvalNo, payMethodTypeCode: pi.payMethodTypeCode || '', cardNo: ci.cardNo || '', issuerName: ci.issuerName || ci.issuerCode || '', statusCode: r.data.statusCode || '', transactionDate: r.data.transactionDate || '', raw: r.data };
}
// 🔁 [정기결제] 빌키 발급 — payMethodTypeCode=81 인증 후 authorizationId로 빌키 발급. 응답 빌키 = paymentInfo.cardInfo.cardNo.
async function _pgKiccIssueBillKey({ shopTransactionId, authorizationId, shopOrderNo, acct }) {
    if (_kiccIsSim()) { const _p = String(authorizationId || '').split('~'); const _l4 = /^\d{4}$/.test(_p[3] || '') ? _p[3] : '0000'; return { ok: true, billKey: 'SIMBILL' + Date.now(), issuerName: '신한카드', issuerCode: 'SH', cardMaskNo: '**** **** **** ' + _l4, payMethodTypeCode: '81', raw: { sim: true } }; }
    if (!acct && !KICC_MID) return { ok: false, error: 'KICC 미설정.' };
    const body = { mallId: acct ? acct.mid : KICC_MID, shopTransactionId, authorizationId, shopOrderNo, approvalReqDate: _yyyymmdd() };   // 요청 해시 불요
    const r = await _kiccPost('/api/ep9/trades/approval', body);
    if (!r.httpOk || !r.data || r.data.resCd !== '0000') return { ok: false, timeout: !(r.data && r.data.resCd), error: (r.data && r.data.resMsg) || r.error || '빌키 발급 실패', raw: r.data };
    const ci = (r.data.paymentInfo || {}).cardInfo || {};
    if (!ci.cardNo) return { ok: false, error: '빌키(cardNo) 응답 누락', raw: r.data };
    return { ok: true, billKey: ci.cardNo, issuerName: ci.issuerName || '', issuerCode: ci.issuerCode || '', cardMaskNo: ci.cardMaskNo || '', payMethodTypeCode: (r.data.paymentInfo || {}).payMethodTypeCode || '81', raw: r.data };
}
// 🔁 [정기결제] 빌키로 결제승인(배치) — POST /api/trades/approval/batch, 빌키는 payMethodInfo.billKeyMethodInfo.batchKey.
async function _pgKiccBillingApprove({ shopTransactionId, shopOrderNo, amount, goodsName, billKey, installmentMonth, acct }) {
    if (_kiccIsSim()) return { ok: true, pgCno: 'SIMBTID' + Date.now(), amount: Number(amount) || 0, approvalNo: 'SIMB' + Math.floor(Math.random() * 1e6), statusCode: 'TS03', raw: { sim: true } };
    if (!acct && !KICC_MID) return { ok: false, error: 'KICC 미설정.' };
    if (!billKey) return { ok: false, error: '빌키가 없습니다.' };
    const body = {
        mallId: acct ? acct.mid : KICC_MID, shopTransactionId, shopOrderNo, approvalReqDate: _yyyymmdd(),
        amount: Number(amount), currency: '00', orderInfo: { goodsName: _kiccSafe(goodsName, 100, '정기결제') },
        payMethodInfo: { billKeyMethodInfo: { batchKey: billKey }, cardMethodInfo: { installmentMonth: Number(installmentMonth) || 0 } }
    };
    const r = await _kiccPost('/api/trades/approval/batch', body);
    if (!r.httpOk || !r.data || r.data.resCd !== '0000') return { ok: false, timeout: !(r.data && r.data.resCd), error: (r.data && r.data.resMsg) || r.error || '정기결제 승인 실패', raw: r.data };
    const pi = r.data.paymentInfo || {}, ci = pi.cardInfo || {};
    return { ok: true, pgCno: r.data.pgCno, amount: Number(r.data.amount) || 0, approvalNo: ci.approvalNo || pi.approvalNo || '', statusCode: r.data.statusCode || '', transactionDate: r.data.transactionDate || '', raw: r.data };
}
// 🏦 ③ 취소/환불(revise) — 원거래 pgCno로 전체취소(reviseTypeCode '40'). ⚠ msgAuthValue(무결성 해시)는 KICC 메시지인증 규격 확인 후 생성 필요.
async function _pgKiccCancel({ shopTransactionId, pgCno, amount, reason, methodKind, acct }) {
    if (_kiccIsSim()) return { ok: true, cancelPgCno: 'SIMC' + Date.now(), cancelAmount: Number(amount) || 0, remainAmount: 0, raw: { sim: true } };
    if (!acct && !KICC_MID) return { ok: false, error: 'KICC 미설정.' };
    const key = acct ? acct.key : _kiccLicenseKey();
    if (!key) return { ok: false, error: acct ? '가맹점 시크릿 키가 없습니다.' : 'KICC 해시키(KICC_LICENSE_KEY 환경변수) 미설정 — 취소 불가.' };
    // 🔐 취소 무결성 해시: HmacSHA256( pgCno + "|" + shopTransactionId ), hex. (규격서 확인값)
    const msgAuthValue = crypto.createHmac('sha256', key).update(`${pgCno}|${shopTransactionId}`).digest('hex');
    // reviseTypeCode: 40=전체취소 / 32=카드 부분취소 / 33=계좌·휴대폰 부분취소.
    const partial = Number(amount) > 0;
    const reviseTypeCode = partial ? (methodKind === 'bank_or_phone' ? '33' : '32') : '40';
    const body = { mallId: acct ? acct.mid : KICC_MID, shopTransactionId, pgCno, reviseTypeCode, cancelReqDate: _yyyymmdd(), msgAuthValue, reviseMessage: _kiccSafe(reason, 100, '') };
    if (partial) body.amount = Number(amount);
    const r = await _kiccPost('/api/trades/revise', body);
    if (!r.httpOk || !r.data || r.data.resCd !== '0000') return { ok: false, unsure: !(r.data && r.data.resCd), error: (r.data && r.data.resMsg) || r.error || '취소 실패', raw: r.data };
    return { ok: true, cancelPgCno: r.data.cancelPgCno, cancelAmount: Number(r.data.cancelAmount) || 0, remainAmount: Number(r.data.remainAmount) || 0, raw: r.data };
}
// 💳 카드 결제 성공 → 주문 결제완료(에스크로) 확정. /api/order/pay 카드분기와 동일 효과(멱등). cb(err, {ok|already})
function _pgFinalizeOrderPaid(orderId, info, cb) {
    db.get(`SELECT * FROM product_orders WHERE id=?`, [orderId], (e, ord) => {
        if (e || !ord) return cb && cb(new Error('주문을 찾을 수 없음'));
        if (['approved', 'shipping', 'delivered', 'confirmed', 'settled'].includes(ord.status)) return cb && cb(null, { already: true });
        if (!['awaiting_payment', 'pending'].includes(ord.status)) return cb && cb(new Error('결제 가능 상태가 아닙니다.'));
        const amount = ord.amount || 0; const admin = _adminAccount(); const date = new Date().toLocaleString('ko-KR');
        db.get(`SELECT name FROM products WHERE id=?`, [ord.productId], (e3, pr) => {
            const pName = (pr && pr.name) || ord.productId;
            _tx(() => {
                db.run('BEGIN IMMEDIATE');
                db.run(`UPDATE product_orders SET status='approved', pay_method='card', pg_approval=?, pg_tid=?, own_mid=? WHERE id=? AND status IN ('awaiting_payment','pending')`,
                    [info.approvalNo || null, info.pgCno || null, info.own_mid || null, orderId], function (fe) {
                        if (fe) { db.run('ROLLBACK'); return cb && cb(fe); }
                        if (this.changes === 0) { db.run('ROLLBACK'); return cb && cb(null, { already: true }); }
                        db.run(`INSERT INTO transactions (buyer, seller, productId, productName, amount, purchaseType, rawDate, date, pay_method, pg_approval, pg_tid, own_mid, pg_moid) VALUES (?,?,?,?,?,'original',?,?,'card',?,?,?,?)`,
                            [ord.buyer, ord.seller, ord.productId, pName, amount, new Date().toISOString(), date, info.approvalNo || null, info.pgCno || null, info.own_mid || null, info.moid || null], function (ie) {
                                if (ie) { db.run('ROLLBACK'); return cb && cb(ie); }
                                const txId = this.lastID;
                                db.run(`UPDATE product_orders SET txId=?, escrow_held=? WHERE id=?`, [txId, info.own_mid ? 0 : amount, orderId]);
                                if (!info.own_mid) db.run(`UPDATE users SET balance = balance + ? WHERE name = ?`, [amount, admin]);   // 카드 자금 → Admin 보관(에스크로)
                                db.run('COMMIT', () => { try { _notifyOrderStatus(ord.buyer, ord.seller, orderId, 'approved', `💳 [카드 결제 완료] ${amount.toLocaleString()}원 결제가 완료되었습니다. 판매자가 상품을 준비합니다.`); } catch (_) {} cb && cb(null, { ok: true, txId }); });
                            });
                    });
            });
        });
    });
}
// 💳 ===== [KICC PG(이지페이 v9) 연동 라우트] — pg_provider=kicc 에서만 동작. 기본(mock)에는 영향 없음. =====
const PG_PUBLIC_BASE = (process.env.PG_PUBLIC_BASE || 'https://earth.rayaox.com').replace(/\/+$/, '');
// KICC 노티(웹훅) 발신 IP 허용목록(공통 보안가이드 확인값: 운영 3 + 개발 1). Cloudflare 경유 시 cf-connecting-ip로 원 IP 확인.
const KICC_WEBHOOK_IPS = new Set(['203.233.72.150', '203.233.72.151', '61.33.211.180', '61.33.205.151']);
function _kiccRealIp(req) { return String(req.headers['cf-connecting-ip'] || (req.headers['x-forwarded-for'] || '').split(',')[0] || req.ip || '').trim(); }
//  ① prepare: 거래등록(webpay) → authPageUrl. 금액은 서버가 주문에서 재확정(클라 변조 방지).
app.post('/api/pg/prepare', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    if (PG_PROVIDER !== 'kicc') return res.status(400).json({ error: '현재 PG는 mock입니다. 카드결제는 기존 흐름(pgPay)을 사용하세요.' });
    const orderId = req.body.orderId ? Number(req.body.orderId) : null;
    const payMethodTypeCode = (String(req.body.payMethodTypeCode || '').trim() === '81') ? '81' : '00';
    const deviceType = (String(req.body.deviceType || 'pc') === 'mobile') ? 'mobile' : 'pc';
    // orderId가 있으면 주문의 실제 금액/판매자/상태를 서버가 강제. 없으면 body.amount(정기결제 인증 등).
    const proceed = async (amount, seller, goodsName, test) => { try {
        let acct = test || null; if (!acct && payMethodTypeCode !== '81') { if (KICC_OWN && !seller) return res.status(409).json({ error: '화면을 새로고침한 뒤 다시 결제해 주세요.' }); const w = await _ownAcct(seller); if (w.error) return res.status(409).json({ error: w.error }); acct = w.a; }
        if (!(amount > 0) && payMethodTypeCode !== '81') return res.status(400).json({ error: '금액을 확인하세요.' });
        const now = new Date().toISOString(); const moid = _pgMoid(orderId);
        db.run(`INSERT INTO pg_payments (provider, mode, moid, orderId, buyer, seller, amount, status, pay_method, created_at, updated_at, own_mid, purpose) VALUES ('kicc', ?, ?, ?, ?, ?, ?, 'requested', 'card', ?, ?, ?, ?)`,
            [KICC_MODE, moid, orderId, me, seller || null, amount || 0, now, now, acct ? acct.mid : null, test ? 'test' : null], async function (ie) {
                if (ie) return res.status(500).json({ error: ie.message });
                const r = await _pgKiccRegister({ shopOrderNo: moid, amount: amount || 0, returnUrl: PG_PUBLIC_BASE + '/api/pg/kicc/return', goodsName, deviceType, payMethodTypeCode, acct });
                if (!r.ok) { if (test) _ownTestFail({ purpose:'test', own_mid:acct.mid }, r.error); db.run(`UPDATE pg_payments SET status='error', fail_reason=?, updated_at=? WHERE moid=?`, [String(r.error).slice(0, 200), new Date().toISOString(), moid]); return res.status(502).json({ error: r.error, moid }); }
                db.run(`UPDATE pg_payments SET raw=?, updated_at=? WHERE moid=?`, [JSON.stringify(r.raw || {}).slice(0, 4000), new Date().toISOString(), moid]);
                res.json({ ok: true, moid, authPageUrl: r.authPageUrl, payMethodTypeCode, displayMode: _kiccDisplayModeEffective() });
            });
        } catch (e) { console.error('결제 준비 오류:', e.message); if (!res.headersSent) res.status(500).json({ error: '결제를 준비하지 못했습니다. 잠시 뒤 다시 시도해 주세요.' }); }
    };
    if (req.body.testUser) {   // 관리자 시험 결제: 승인 확인 뒤 바로 전액 취소
        if (!requireAdmin(req, res)) return; const name = String(req.body.testUser);
        return _dbAll(`SELECT IFNULL(mid,'') mid FROM users WHERE name=?`, [name]).then(async ([u]) => { const a = u && _hasMid(u.mid) ? await _ownByMid(u.mid) : null; if (!a || a.user !== name || (!a.key && !_kiccIsSim())) return res.status(400).json({ error: '시크릿 키를 먼저 넣어 주세요.' }); return proceed(1000, name, 'KICC 연결 시험', a); }).catch(e => { if (!res.headersSent) res.status(500).json({ error: e.message }); });
    }
    if (orderId) {
        db.get(`SELECT o.*, p.name AS pName FROM product_orders o LEFT JOIN products p ON p.id=o.productId WHERE o.id=?`, [orderId], (e, ord) => {
            if (e || !ord) return res.status(404).json({ error: '주문을 찾을 수 없습니다.' });
            if (ord.buyer !== me) return res.status(403).json({ error: '본인 주문만 결제할 수 있습니다.' });
            if (!['awaiting_payment', 'pending'].includes(ord.status)) return res.status(409).json({ error: '결제 가능 상태가 아닙니다.' });
            _requireSellerMid(ord.seller, (blocked) => {   // 💳 가맹점 MID 게이트
                if (blocked) return res.status(409).json({ error: blocked });
                proceed(Math.floor(ord.amount || 0), ord.seller, ord.pName || '주문결제');
            });
        });
    } else {
        proceed(Math.floor(Number(req.body.amount) || 0), payMethodTypeCode === '81' ? null : (String(req.body.seller || '') || null), (req.body.goodsName || (payMethodTypeCode === '81' ? '정기결제 등록' : '결제')));
    }
});
//  ② approve: returnUrl에서 받은 authorizationId로 서버 승인(멱등). 성공 시 금액검증 후 주문 결제완료(에스크로) 확정.
app.post('/api/pg/approve', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const moid = String(req.body.moid || '').trim();
    const authorizationId = String(req.body.authorizationId || req.body.authToken || '').trim();
    if (!moid) return res.status(400).json({ error: 'moid가 없습니다.' });
    if (!authorizationId) return res.status(400).json({ error: '인증정보(authorizationId)가 없습니다.' });
    db.get(`SELECT * FROM pg_payments WHERE moid=?`, [moid], async (e, pay) => {
        if (e || !pay) return res.status(404).json({ error: '결제 세션을 찾을 수 없습니다.' });
        if (pay.buyer !== me) return res.status(403).json({ error: '본인 결제만 승인할 수 있습니다.' });
        if (pay.status === 'approved') return res.json({ ok: true, already: true, approvalNo: pay.approvalNo, tid: pay.tid });   // 멱등
        if (pay.status === 'captured') return res.json({ ok: true, already: true, approvalNo: pay.approvalNo, tid: pay.tid });
        if (pay.status !== 'requested') return res.status(409).json({ error: '이미 끝난 결제입니다. 처음부터 다시 결제해 주세요.' });
        let acct = null; try { acct = await _payAcct(pay); if (pay.orderId) { const [o] = await _dbAll(`SELECT status FROM product_orders WHERE id=?`, [pay.orderId]); if (!o || !['awaiting_payment', 'pending'].includes(o.status)) return res.status(409).json({ error: '이미 결제됐거나 취소된 주문입니다. 카드는 승인하지 않았습니다.' }); } }
        catch (e) { return res.status(500).json({ error: e.message }); }
        const out = await _pgKiccApprove({ shopTransactionId: moid, authorizationId, shopOrderNo: moid, acct });
        if (!out.ok) _ownTestFail(pay, out.error);
        if (!out.ok) {
            // ⏱ 승인 타임아웃/네트워크 단절 = 모호 상태 → 망취소(거래조회 후 승인됐으면 즉시 취소)로 중복과금 방지.
            if (out.timeout) {
                _pgKiccNetCancel({ shopTransactionId: moid, transactionDate: _yyyymmdd(), reason: '승인 응답 타임아웃 망취소', acct }).then((nc) => {
                    const st = (nc && nc.ok) ? 'canceled' : 'ambiguous';   // ambiguous = 수기 확인 필요
                    db.run(`UPDATE pg_payments SET status=?, fail_reason=?, updated_at=? WHERE moid=?`, [st, '승인 타임아웃' + (nc && nc.needManual ? '·망취소 실패(수기확인)' : '·망취소'), new Date().toISOString(), moid]);
                }).catch(() => {});
                return res.status(504).json({ error: '결제 승인 응답이 지연되었습니다. 중복결제 방지를 위해 취소 처리 중이니 잠시 후 결제내역을 확인하세요.' });
            }
            db.run(`UPDATE pg_payments SET status='error', fail_reason=?, updated_at=? WHERE moid=?`, [String(out.error).slice(0, 200), new Date().toISOString(), moid]); return res.status(502).json({ error: out.error });
        }
        // 🔒 금액 재검증 — 승인금액이 주문/요청 금액과 다르면 즉시 취소하고 거부.
        if (pay.amount > 0 && Number(out.amount) !== Number(pay.amount)) {
            try { await _pgKiccCancel({ shopTransactionId: moid + 'X', pgCno: out.pgCno, amount: 0, reason: '금액불일치 자동취소', acct }); } catch (_) {}
            db.run(`UPDATE pg_payments SET status='error', fail_reason='금액불일치', updated_at=? WHERE moid=?`, [new Date().toISOString(), moid]);
            return res.status(409).json({ error: '결제 금액이 일치하지 않아 취소되었습니다.' });
        }
        // 💳 허용 카드사 검증 — 미허용 카드면 즉시 취소하고 거부(신한 전용 등).
        if (pay.purpose !== 'test' && !_cardIssuerAllowed(out.issuerName)) {
            try { await _pgKiccCancel({ shopTransactionId: moid + 'C', pgCno: out.pgCno, amount: 0, reason: '미허용 카드사 자동취소', acct }); } catch (_) {}
            db.run(`UPDATE pg_payments SET status='error', fail_reason='미허용 카드사', updated_at=? WHERE moid=?`, [new Date().toISOString(), moid]);
            return res.status(400).json({ error: '현재 ' + (_allowedIssuersLabel() || '지정 카드') + '만 결제할 수 있습니다. (' + (out.issuerName || '해당 카드') + ' 불가)' });
        }
        const now = new Date().toISOString();
        db.run(`UPDATE pg_payments SET status='approved', tid=?, approvalNo=?, pay_method=?, approved_at=?, updated_at=?, raw=? WHERE moid=?`,
            [out.pgCno || null, out.approvalNo || null, out.payMethodTypeCode || 'card', now, now, JSON.stringify(out.raw || {}).slice(0, 4000), moid], () => {
                if (pay.purpose === 'test') return _ownTestDone(pay, out).then(x => x.ok ? res.json(x) : res.status(502).json({ error: x.error })).catch(e => res.status(500).json({ error: e.message }));
                // 주문 결제완료 확정 — orderId가 있을 때만. 주문에 반영하지 못했거나 이미 다른 카드로 결제된 주문이면 이 결제를 취소한다.
                if (pay.orderId) {
                    _pgFinalizeOrderPaid(pay.orderId, { pgCno: out.pgCno, approvalNo: out.approvalNo, own_mid: pay.own_mid, moid }, async (fe, fr) => {
                        try { let bad = !!fe; if (!bad && fr && fr.already) { const [o] = await _dbAll(`SELECT pg_tid FROM product_orders WHERE id=?`, [pay.orderId]); bad = !o || o.pg_tid !== out.pgCno; }
                            if (bad) { const c = await _payCancel(moid, 'dup', pay.amount, '주문 반영 실패 자동취소'); return res.status(409).json({ error: c.ok ? '이미 처리된 주문이라 이번 결제는 취소했습니다.' : '주문에 반영하지 못했고 카드 취소도 확인하지 못했습니다. 관리자에게 문의해 주세요.' }); } } catch (e) { return res.status(500).json({ error: '결제 결과를 저장하지 못했습니다. 관리자에게 문의해 주세요.' }); }
                        res.json({ ok: true, approvalNo: out.approvalNo, tid: out.pgCno, order: (fr && fr.ok) ? 'paid' : (fr && fr.already) ? 'already' : 'ok' });
                    });
                } else {
                    res.json({ ok: true, approvalNo: out.approvalNo, tid: out.pgCno, billing: out.payMethodTypeCode === '81' });
                }
            });
    });
});
//  ③ return: 결제창이 브라우저를 되돌려보내는 landing(returnUrl). KICC 콘솔에 등록할 공개 URL.
app.all('/api/pg/kicc/return', (req, res) => {
    // 결제창(팝업/리다이렉트)에서 부모창으로 결과 전달 후 닫힘. 실제 승인은 서버 approve에서 수행.
    const payload = Object.assign({}, req.query, req.body);
    const safe = JSON.stringify(payload).replace(/</g, '\\u003c');
    // 결과를 여러 경로로 본 화면에 전달(팝업/탭/opener 끊김에 안전): ① localStorage ② BroadcastChannel ③ opener/parent postMessage
    res.set('Content-Type', 'text/html; charset=utf-8').send(
        '<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">'
        + '<body style="font-family:system-ui,sans-serif;padding:40px 24px;text-align:center;color:#0f172a;">'
        + '<div style="font-size:40px;margin-bottom:10px;">✅</div>'
        + '<p style="font-size:15px;font-weight:700;margin:0 0 6px;">결제 확인이 완료되었습니다.</p>'
        + '<p style="font-size:13px;color:#64748b;margin:0;">이 창은 곧 자동으로 닫힙니다. 닫히지 않으면 이 창을 닫고 원래 화면으로 돌아가세요.</p>'
        + '<script>try{var d=' + safe + ';d.__ts=Date.now();'
        + 'try{localStorage.setItem("KICC_RETURN",JSON.stringify(d));}catch(_){}'
        + 'try{var bc=new BroadcastChannel("kicc_pay");bc.postMessage({type:"KICC_RETURN",data:d});setTimeout(function(){try{bc.close();}catch(_){} },500);}catch(_){}'
        + 'try{if(window.opener)window.opener.postMessage({type:"KICC_RETURN",data:d},"*");else if(window.parent!==window)window.parent.postMessage({type:"KICC_RETURN",data:d},"*");}catch(_){}'
        // iframe/팝업이면 부모가 결과를 받으니 창만 닫고, 전면 리다이렉트(opener·parent 없음)면 앱으로 복귀 → 부트에서 승인 이어감.
        + '}catch(e){}var isTop=(!window.opener&&window.parent===window);'
        + 'if(isTop){setTimeout(function(){location.replace(' + JSON.stringify(PG_PUBLIC_BASE + '/') + ');},400);}'
        + 'else{setTimeout(function(){try{window.close();}catch(_){}} ,600);}</script></body>');
});
//  ④ webhook(노티): KICC 서버 비동기 알림. IP 허용목록 + 멱등(pgCno/moid)으로 안전 처리 후 반드시 {resCd:"0000"} 응답.
app.post('/api/pg/kicc/webhook', (req, res) => {
    const ip = _kiccRealIp(req);
    const body = req.body || {};
    try { console.log('[KICC webhook]', ip, JSON.stringify(body).slice(0, 500)); } catch (_) {}
    const trusted = KICC_WEBHOOK_IPS.has(ip);
    if (!trusted) console.warn('[KICC webhook] 신뢰되지 않은 IP:', ip, '(Cloudflare 경유면 cf-connecting-ip 확인) — 데이터 대조로만 처리');
    const moid = String(body.shopOrderNo || body.shopTransactionId || '').trim();
    const pgCno = String(body.pgCno || '').trim();
    // 판별(규격): notiType(10승인·20변경/취소·30입금·40에스크로·50환불완료·51이체불능·70은련) + statusCode(TS02승인취소·TS03매입요청·ES04입금완료·RF02환불완료).
    const statusCode = String(body.statusCode || '').trim().toUpperCase();
    const notiType = String(body.notiType || '').trim();
    const isCancel = (statusCode === 'TS02' || statusCode === 'RF02' || notiType === '20' || notiType === '50');
    const isDeposit = (statusCode === 'ES04' || notiType === '30');   // 가상계좌 입금완료 → 결제확정
    const finish = () => res.json({ resCd: '0000', resMsg: '정상' });   // 규격 정상응답 — 재전송(3분·최대10회) 방지
    if (!moid) return finish();
    db.get(`SELECT * FROM pg_payments WHERE moid=?`, [moid], async (e, pay) => {
        if (e || !pay) return finish();
        let look = null; if ((isCancel || isDeposit) && !_kiccIsSim()) { try { look = await _payLook(pay); } catch (_) {} }   // 이 주소는 누구나 부를 수 있다
        const nowISO = new Date().toISOString();
        if (isCancel) {
            if (pay.status !== 'canceled' && !/"st":"wait"/.test(pay.cancels || '') && (_kiccIsSim() || _payGone(look))) db.run(`UPDATE pg_payments SET status='canceled', canceled_at=?, updated_at=? WHERE moid=?`, [nowISO, nowISO, moid]);
            return finish();
        }
        if (isDeposit) {
            // 가상계좌 입금완료 = 비동기 결제확정. 멱등: 이미 approved면 스킵, 아니면 확정 + 주문 에스크로 반영.
            if (['requested','error'].includes(pay.status) && (_kiccIsSim() || (look && look.ok && look.found && look.status.toUpperCase() === 'ES04' && look.amount === Number(pay.amount)))) {
                db.run(`UPDATE pg_payments SET status='approved', tid=COALESCE(tid,?), approved_at=?, updated_at=? WHERE moid=?`, [pgCno || null, nowISO, nowISO, moid], () => {
                    if (pay.orderId) _pgFinalizeOrderPaid(pay.orderId, { pgCno: pgCno || pay.tid, approvalNo: pay.approvalNo, own_mid: pay.own_mid, moid }, () => {});
                });
            }
            return finish();
        }
        // 그 외(매입요청 TS03 등): pgCno만 보정 기록(카드 주문 확정은 동기 approve 경로에서만 → 이중처리 방지).
        if (trusted && pay.status !== 'approved') db.run(`UPDATE pg_payments SET tid=COALESCE(tid,?), updated_at=? WHERE moid=?`, [pgCno || null, nowISO, moid]);
        finish();
    });
});
// 🔁 [정기결제] 빌키 청구 공용 헬퍼 — 라우트(수동)·구독크론(자동) 공용. orderId면 주문확정, 아니면 거래내역 기록(인앱 잔액 변동 없음·카드 통과). cb(err,{amount,approvalNo,tid,moid})
function _billingCharge(opts, cb) {
    const billingId = Number(opts.billingId) || 0;
    db.get(`SELECT * FROM billing_keys WHERE id=? AND status='active'`, [billingId], (e, bk) => {
        if (e || !bk) return cb && cb(new Error('유효한 빌링키를 찾을 수 없습니다.'));
        const amount = Math.floor(Number(opts.amount) || 0);
        if (!(amount > 0)) return cb && cb(new Error('청구 금액을 확인하세요.'));
        _ownAcct(opts.seller).then(w => {
        if (w.error || w.a) return cb && cb(new Error(w.error || '이 상점은 저장한 카드로 결제할 수 없습니다. [새 카드로 결제]를 골라 주세요.'));
        const moid = _pgMoid(opts.orderId || null); const now = new Date().toISOString();
        db.run(`INSERT INTO pg_payments (provider, mode, moid, orderId, buyer, seller, amount, status, pay_method, created_at, updated_at) VALUES ('kicc', ?, ?, ?, ?, ?, ?, 'requested', 'billing', ?, ?)`,
            [KICC_MODE, moid, opts.orderId || null, bk.owner, opts.seller || null, amount, now, now], async function (ie) {
                if (ie) return cb && cb(ie);
                const out = await _pgKiccBillingApprove({ shopTransactionId: moid, shopOrderNo: moid, amount, goodsName: opts.goodsName, billKey: bk.billKey, installmentMonth: 0 });
                if (!out.ok && out.timeout) { const nc = await _pgKiccNetCancel({ shopTransactionId: moid, transactionDate: _yyyymmdd(), reason: '자동결제 응답 없음 망취소' }); db.run(`UPDATE pg_payments SET status=?, fail_reason='응답 없음', updated_at=? WHERE moid=?`, [nc.ok ? 'canceled' : 'ambiguous', new Date().toISOString(), moid]); return cb && cb(new Error('결제 결과를 확인하지 못했습니다. 잠시 뒤 결제내역을 확인해 주세요.')); }
                if (!out.ok) { db.run(`UPDATE pg_payments SET status='error', fail_reason=?, updated_at=? WHERE moid=?`, [String(out.error).slice(0, 200), new Date().toISOString(), moid]); return cb && cb(new Error(out.error)); }
                const n2 = new Date().toISOString();
                db.run(`UPDATE pg_payments SET status='approved', tid=?, approvalNo=?, approved_at=?, updated_at=?, raw=? WHERE moid=?`, [out.pgCno || null, out.approvalNo || null, n2, n2, JSON.stringify(out.raw || {}).slice(0, 4000), moid]);
                if (opts.orderId) { _pgFinalizeOrderPaid(opts.orderId, { pgCno: out.pgCno, approvalNo: out.approvalNo, moid }, () => cb && cb(null, { amount: out.amount, approvalNo: out.approvalNo, tid: out.pgCno, moid })); }
                else {
                    const dateStr = new Date().toLocaleString('ko-KR');
                    db.run(`INSERT INTO transactions (buyer, seller, productName, amount, purchaseType, rawDate, date, pay_method, pg_approval, pg_tid) VALUES (?,?,?,?,?,?,?, 'card', ?, ?)`,
                        [bk.owner, opts.seller || 'Alpha K(Root)', opts.goodsName || '정기결제', amount, (opts.subscriptionId ? 'subscription' : 'billing'), now, dateStr, out.approvalNo || null, out.pgCno || null], () => cb && cb(null, { amount: out.amount, approvalNo: out.approvalNo, tid: out.pgCno, moid }));
                }
            });
        }).catch(e => cb && cb(e));
    });
}
// 📅 다음 청구일 계산(앵커=이전 청구예정일 기준, 드리프트 방지). 월말 안전은 JS 롤오버에 위임.
function _addIntervalISO(fromISO, type, count) {
    const d = new Date(fromISO); count = Number(count) || 1;
    if (type === 'weekly') d.setDate(d.getDate() + 7 * count);
    else if (type === 'daily') d.setDate(d.getDate() + count);
    else d.setMonth(d.getMonth() + count);   // monthly 기본
    return d.toISOString();
}
// 🔁 [구독 자동청구 크론] nextChargeAt 도래한 active 구독을 빌키로 청구. 실패 3회 누적 시 중단(failed), 그 전엔 1일 뒤 재시도. pg_provider=kicc에서만 동작.
function _subscriptionSweep() {
    try {
        if (PG_PROVIDER !== 'kicc') return;   // mock(기본)에선 자동청구 없음
        const nowISO = new Date().toISOString();
        db.all(`SELECT * FROM subscriptions WHERE status='active' AND nextChargeAt IS NOT NULL AND nextChargeAt<=? ORDER BY id LIMIT 50`, [nowISO], (e, rows) => {
            if (e || !rows || !rows.length) return;
            rows.forEach(sub => {
                // 🗓 해지 예정일 도래 → 청구하지 않고 만료(이용기간 종료). 클라우드저장소는 미러 off(용량 회수).
                if (sub.cancel_at && new Date(sub.cancel_at) <= new Date()) {
                    db.run(`UPDATE subscriptions SET status='canceled', updated_at=? WHERE id=?`, [new Date().toISOString(), sub.id]);
                    if (sub.kind === 'backup') db.run(`INSERT INTO mirror_prefs (userName, enabled) VALUES (?,0) ON CONFLICT(userName) DO UPDATE SET enabled=0`, [sub.owner]);
                    console.log('[구독 해지예정 만료]', sub.id, sub.owner);
                    return;
                }
                _billingCharge({ billingId: sub.billingId, amount: sub.amount, goodsName: sub.goodsName, seller: sub.seller, subscriptionId: sub.id }, (err, out) => {
                    const now = new Date();
                    if (err) {
                        const fc = (sub.failCount || 0) + 1;
                        if (fc >= 3) { db.run(`UPDATE subscriptions SET status='failed', failCount=?, updated_at=? WHERE id=?`, [fc, now.toISOString(), sub.id]); console.warn('[구독 자동청구 중단(3회 실패)]', sub.id, err.message); }
                        else { db.run(`UPDATE subscriptions SET failCount=?, nextChargeAt=?, updated_at=? WHERE id=?`, [fc, _addIntervalISO(now.toISOString(), 'daily', 1), now.toISOString(), sub.id]); console.warn('[구독 자동청구 실패·재시도 예약]', sub.id, err.message); }
                    } else {
                        db.run(`UPDATE subscriptions SET failCount=0, lastChargedAt=?, lastPgCno=?, nextChargeAt=?, updated_at=? WHERE id=?`,
                            [now.toISOString(), out.tid || null, _addIntervalISO(sub.nextChargeAt, sub.intervalType, sub.intervalCount), now.toISOString(), sub.id]);
                        console.log('[구독 자동청구]', sub.id, out.amount + '원', '→ 다음', sub.intervalType);
                    }
                });
            });
        });
    } catch (_) {}
}
setTimeout(_subscriptionSweep, 60 * 1000);
setInterval(_subscriptionSweep, 60 * 60 * 1000);

// 🔁 ===== [정기결제(빌링)] 빌키 발급 → 보관 → 빌키로 청구 =====
//  ① issue: 81-인증(prepare payMethodTypeCode=81) 복귀 후 authorizationId로 빌키 발급 + 서버 보관. 🔐 빌키는 클라에 반환하지 않음(마스킹카드만).
app.post('/api/pg/billing/issue', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    if (PG_PROVIDER !== 'kicc') return res.status(400).json({ error: '현재 PG는 mock입니다.' });
    const moid = String(req.body.moid || '').trim();
    const authorizationId = String(req.body.authorizationId || req.body.authToken || '').trim();
    if (!moid || !authorizationId) return res.status(400).json({ error: 'moid/authorizationId가 필요합니다.' });
    db.get(`SELECT * FROM pg_payments WHERE moid=?`, [moid], async (e, pay) => {
        if (e || !pay) return res.status(404).json({ error: '결제 세션을 찾을 수 없습니다.' });
        if (pay.buyer !== me) return res.status(403).json({ error: '본인 요청만 처리할 수 있습니다.' });
        const out = await _pgKiccIssueBillKey({ shopTransactionId: moid, authorizationId, shopOrderNo: moid });
        if (!out.ok) { db.run(`UPDATE pg_payments SET status='error', fail_reason=?, updated_at=? WHERE moid=?`, [String(out.error).slice(0, 200), new Date().toISOString(), moid]); return res.status(502).json({ error: out.error }); }
        if (!_cardIssuerAllowed(out.issuerName)) { db.run(`UPDATE pg_payments SET status='error', fail_reason='미허용 카드사', updated_at=? WHERE moid=?`, [new Date().toISOString(), moid]); return res.status(400).json({ error: '현재 ' + (_allowedIssuersLabel() || '지정 카드') + '만 등록할 수 있습니다. (' + (out.issuerName || '해당 카드') + ' 불가)' }); }
        const now = new Date().toISOString();
        db.run(`INSERT INTO billing_keys (owner, billKey, issuerName, issuerCode, cardMaskNo, payMethodTypeCode, label, status, created_at, updated_at) VALUES (?,?,?,?,?,?,?, 'active', ?, ?)`,
            [me, out.billKey, out.issuerName, out.issuerCode, out.cardMaskNo, out.payMethodTypeCode, (out.issuerName || '카드') + ' ' + (out.cardMaskNo || ''), now, now], function (ie) {
                if (ie) return res.status(500).json({ error: ie.message });
                db.run(`UPDATE pg_payments SET status='billing_registered', tid=?, updated_at=? WHERE moid=?`, [out.billKey ? 'BILL' : null, now, moid]);
                // 🔐 billKey는 응답에서 제외 — billingId·마스킹카드만.
                res.json({ ok: true, billingId: this.lastID, cardMaskNo: out.cardMaskNo, issuerName: out.issuerName });
            });
    });
});
//  ② list: 내 빌링키 목록(마스킹). 빌키 원문은 절대 미노출.
app.get('/api/pg/billing/list', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    db.all(`SELECT id, issuerName, cardMaskNo, payMethodTypeCode, label, status, created_at FROM billing_keys WHERE owner=? AND status='active' ORDER BY id DESC`, [me], (e, rows) => {
        if (e) return res.status(500).json({ error: e.message });
        res.json(rows || []);
    });
});
//  ③ charge: 보관된 빌키로 정기 청구(배치승인). 본인 빌키 또는 관리자만. orderId 있으면 주문 에스크로 확정.
app.post('/api/pg/billing/charge', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const billingId = Number(req.body.billingId) || 0;
    const orderId = req.body.orderId ? Number(req.body.orderId) : null;
    if (!billingId) return res.status(400).json({ error: 'billingId가 필요합니다.' });
    db.get(`SELECT * FROM billing_keys WHERE id=? AND status='active'`, [billingId], (e, bk) => {
        if (e || !bk) return res.status(404).json({ error: '유효한 빌링키를 찾을 수 없습니다.' });
        if (bk.owner !== me && !isAdminName(me)) return res.status(403).json({ error: '본인 빌링키만 청구할 수 있습니다.' });
        const done = (err, out) => err ? res.status(502).json({ error: err.message }) : res.json({ ok: true, billingId, amount: out.amount, approvalNo: out.approvalNo, tid: out.tid, moid: out.moid });
        if (orderId) {
            db.get(`SELECT o.*, p.name AS pName FROM product_orders o LEFT JOIN products p ON p.id=o.productId WHERE o.id=?`, [orderId], (oe, ord) => {
                if (oe || !ord) return res.status(404).json({ error: '주문을 찾을 수 없습니다.' });
                if (ord.buyer !== bk.owner) return res.status(403).json({ error: '빌링키 소유자의 주문이 아닙니다.' });
                if (!['awaiting_payment', 'pending'].includes(ord.status)) return res.status(409).json({ error: '결제 가능 상태가 아닙니다.' });
                _billingCharge({ billingId, amount: ord.amount, seller: ord.seller, goodsName: ord.pName || '정기결제', orderId }, done);
            });
        } else {
            _billingCharge({ billingId, amount: req.body.amount, seller: null, goodsName: req.body.goodsName || '정기결제' }, done);
        }
    });
});
// 🔁 ===== [정기결제 구독] 생성·목록·일시정지·재개·해지·즉시청구 =====
//  create: 빌키 기반 구독 생성. intervalType monthly|weekly|daily, firstChargeNow=true면 즉시 1회 청구 후 다음주기 예약.
app.post('/api/pg/subscriptions', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const billingId = Number(req.body.billingId) || 0;
    const amount = Math.floor(Number(req.body.amount) || 0);
    const intervalType = ['monthly', 'weekly', 'daily'].includes(String(req.body.intervalType)) ? String(req.body.intervalType) : 'monthly';
    const intervalCount = Math.max(1, Math.floor(Number(req.body.intervalCount) || 1));
    const goodsName = _kiccSafe(req.body.goodsName, 100, '정기구독');
    const seller = req.body.seller ? String(req.body.seller) : null;
    if (!billingId || !(amount > 0)) return res.status(400).json({ error: 'billingId와 금액을 확인하세요.' });
    db.get(`SELECT * FROM billing_keys WHERE id=? AND status='active'`, [billingId], (e, bk) => {
        if (e || !bk) return res.status(404).json({ error: '유효한 빌링키를 찾을 수 없습니다.' });
        if (bk.owner !== me && !isAdminName(me)) return res.status(403).json({ error: '본인 빌링키로만 구독할 수 있습니다.' });
        const now = new Date();
        const firstNow = (req.body.firstChargeNow === true || String(req.body.firstChargeNow) === 'true');
        const nextAt = firstNow ? _addIntervalISO(now.toISOString(), intervalType, intervalCount) : (req.body.nextChargeAt ? new Date(req.body.nextChargeAt).toISOString() : _addIntervalISO(now.toISOString(), intervalType, intervalCount));
        db.run(`INSERT INTO subscriptions (owner, billingId, seller, amount, goodsName, intervalType, intervalCount, nextChargeAt, status, label, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?, 'active', ?, ?, ?)`,
            [bk.owner, billingId, seller, amount, goodsName, intervalType, intervalCount, nextAt, goodsName, now.toISOString(), now.toISOString()], function (ie) {
                if (ie) return res.status(500).json({ error: ie.message });
                const subId = this.lastID;
                if (firstNow) { _billingCharge({ billingId, amount, seller, goodsName, subscriptionId: subId }, (err, out) => {
                    if (err) { db.run(`UPDATE subscriptions SET failCount=1, updated_at=? WHERE id=?`, [new Date().toISOString(), subId]); return res.json({ ok: true, id: subId, nextChargeAt: nextAt, firstCharge: { ok: false, error: err.message } }); }
                    db.run(`UPDATE subscriptions SET lastChargedAt=?, lastPgCno=? WHERE id=?`, [new Date().toISOString(), out.tid || null, subId]);
                    res.json({ ok: true, id: subId, nextChargeAt: nextAt, firstCharge: { ok: true, approvalNo: out.approvalNo, amount: out.amount } });
                }); }
                else res.json({ ok: true, id: subId, nextChargeAt: nextAt });
            });
    });
});
app.get('/api/pg/subscriptions', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const all = isAdminName(me) && (req.query.all === '1' || req.query.all === 'true');
    const sql = all ? `SELECT * FROM subscriptions ORDER BY id DESC LIMIT 500` : `SELECT * FROM subscriptions WHERE owner=? ORDER BY id DESC`;
    db.all(sql, all ? [] : [me], (e, rows) => e ? res.status(500).json({ error: e.message }) : res.json(rows || []));
});
function _subAction(req, res, apply) {
    const me = requireUser(req, res); if (!me) return;
    const id = Number(req.params.id) || 0;
    db.get(`SELECT * FROM subscriptions WHERE id=?`, [id], (e, sub) => {
        if (e || !sub) return res.status(404).json({ error: '구독을 찾을 수 없습니다.' });
        if (sub.owner !== me && !isAdminName(me)) return res.status(403).json({ error: '본인 구독만 변경할 수 있습니다.' });
        apply(sub);
    });
}
app.post('/api/pg/subscriptions/:id/pause', (req, res) => _subAction(req, res, (sub) => db.run(`UPDATE subscriptions SET status='paused', updated_at=? WHERE id=?`, [new Date().toISOString(), sub.id], () => res.json({ ok: true, status: 'paused' }))));
app.post('/api/pg/subscriptions/:id/resume', (req, res) => _subAction(req, res, (sub) => { const next = (sub.nextChargeAt && new Date(sub.nextChargeAt) > new Date()) ? sub.nextChargeAt : _addIntervalISO(new Date().toISOString(), sub.intervalType, sub.intervalCount); db.run(`UPDATE subscriptions SET status='active', failCount=0, cancel_at=NULL, nextChargeAt=?, updated_at=? WHERE id=?`, [next, new Date().toISOString(), sub.id], () => { if (sub.kind === 'backup') db.run(`INSERT INTO mirror_prefs (userName, enabled) VALUES (?,1) ON CONFLICT(userName) DO UPDATE SET enabled=1`, [sub.owner]); res.json({ ok: true, status: 'active', nextChargeAt: next }); }); }));
// 해지 — 클라우드저장소(backup)는 '월할 유지': 이미 결제한 기간(nextChargeAt)까지 이용 후 만료. 그 외 구독은 즉시 해지.
app.post('/api/pg/subscriptions/:id/cancel', (req, res) => _subAction(req, res, (sub) => {
    const now = new Date();
    if (sub.kind === 'backup' && sub.status === 'active' && sub.nextChargeAt && new Date(sub.nextChargeAt) > now) {
        db.run(`UPDATE subscriptions SET cancel_at=?, updated_at=? WHERE id=?`, [sub.nextChargeAt, now.toISOString(), sub.id], () => res.json({ ok: true, status: 'active', canceling: true, cancelAt: sub.nextChargeAt }));
    } else {
        db.run(`UPDATE subscriptions SET status='canceled', updated_at=? WHERE id=?`, [now.toISOString(), sub.id], () => { if (sub.kind === 'backup') db.run(`INSERT INTO mirror_prefs (userName, enabled) VALUES (?,0) ON CONFLICT(userName) DO UPDATE SET enabled=0`, [sub.owner]); res.json({ ok: true, status: 'canceled' }); });
    }
}));
app.post('/api/pg/subscriptions/:id/charge-now', (req, res) => _subAction(req, res, (sub) => {
    if (sub.status === 'canceled') return res.status(409).json({ error: '해지된 구독입니다.' });
    _billingCharge({ billingId: sub.billingId, amount: sub.amount, seller: sub.seller, goodsName: sub.goodsName, subscriptionId: sub.id }, (err, out) => {
        if (err) return res.status(502).json({ error: err.message });
        db.run(`UPDATE subscriptions SET lastChargedAt=?, lastPgCno=?, failCount=0, updated_at=? WHERE id=?`, [new Date().toISOString(), out.tid || null, new Date().toISOString(), sub.id]);
        res.json({ ok: true, amount: out.amount, approvalNo: out.approvalNo, tid: out.tid });
    });
}));
//  ④ delete: 빌링키 비활성(로컬). ⚠ KICC 빌키 삭제 API는 규격 확인 후 연동.
app.post('/api/pg/billing/delete', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const billingId = Number(req.body.billingId) || 0;
    db.get(`SELECT owner FROM billing_keys WHERE id=?`, [billingId], (e, bk) => {
        if (e || !bk) return res.status(404).json({ error: '빌링키를 찾을 수 없습니다.' });
        if (bk.owner !== me && !isAdminName(me)) return res.status(403).json({ error: '본인 빌링키만 삭제할 수 있습니다.' });
        db.run(`UPDATE billing_keys SET status='deleted', updated_at=? WHERE id=?`, [new Date().toISOString(), billingId], () => res.json({ ok: true }));
    });
});
// 💳 ===== [간편결제] 결제 비밀번호(PIN) + 저장카드 원탭 결제(배민·쿠팡식) =====
// 🔐 PIN은 평문 저장 금지 — pbkdf2(10만회) 해시(salt$hash)로만. 5회 오류 시 잠금.
function _makePinHash(pin) { const salt = crypto.randomBytes(8).toString('hex'); const h = crypto.pbkdf2Sync(String(pin), salt, 100000, 32, 'sha256').toString('hex'); return salt + '$' + h; }
function _verifyPin(pin, stored) { try { const i = String(stored || '').indexOf('$'); if (i < 0) return false; const salt = stored.slice(0, i), h = stored.slice(i + 1); const c = crypto.pbkdf2Sync(String(pin), salt, 100000, 32, 'sha256').toString('hex'); const a = Buffer.from(c, 'hex'), b = Buffer.from(h, 'hex'); return a.length === b.length && crypto.timingSafeEqual(a, b); } catch (_) { return false; } }
// 🫆 [생체인증/WebAuthn] 챌린지 저장소(사용자별, 3분 TTL) + RP ID/origin
const BIO_CHALLENGES = new Map();   // userName -> { ch, exp }
function _bioRpId() { try { return new URL(PG_PUBLIC_BASE).hostname; } catch (_) { return 'earth.rayaox.com'; } }
function _bioOrigin() { return PG_PUBLIC_BASE.replace(/\/+$/, ''); }
function _bioSetChallenge(name) { const ch = crypto.randomBytes(32).toString('base64url'); BIO_CHALLENGES.set(name, { ch, exp: Date.now() + 3 * 60 * 1000 }); return ch; }
function _bioGetChallenge(name) { const c = BIO_CHALLENGES.get(name); if (!c || c.exp < Date.now()) { BIO_CHALLENGES.delete(name); return null; } return c.ch; }
// 결제 생체인증 검증 — 등록된 공개키(SPKI)로 assertion 서명 검증. cb(err|null, ok)
function _verifyBioAssertion(name, bio, cb) {
    try {
        bio = bio || {};
        const issued = _bioGetChallenge(name);
        if (!issued) return cb(new Error('생체인증 시간이 만료되었습니다. 다시 시도해 주세요.'));
        db.get(`SELECT publicKey FROM webauthn_creds WHERE userName=? AND credId=?`, [name, String(bio.credId || '')], (e, row) => {
            if (e || !row) return cb(new Error('등록된 생체인증 정보가 없습니다.'));
            try {
                const clientDataBuf = Buffer.from(String(bio.clientDataJSON || ''), 'base64');
                const cd = JSON.parse(clientDataBuf.toString('utf8'));
                if (cd.type !== 'webauthn.get') return cb(new Error('인증 유형 오류'));
                if (cd.challenge !== issued) return cb(new Error('인증 챌린지 불일치'));
                if (cd.origin !== _bioOrigin()) return cb(new Error('origin 불일치'));
                const authData = Buffer.from(String(bio.authenticatorData || ''), 'base64');
                const sig = Buffer.from(String(bio.signature || ''), 'base64');
                if (authData.length < 37) return cb(new Error('인증 데이터 오류'));
                if (!(authData[32] & 0x04)) return cb(new Error('생체(사용자 검증)가 수행되지 않았습니다.'));   // UV flag
                const hash = crypto.createHash('sha256').update(clientDataBuf).digest();
                const signed = Buffer.concat([authData, hash]);
                const pub = crypto.createPublicKey({ key: Buffer.from(row.publicKey, 'base64'), format: 'der', type: 'spki' });
                const ok = crypto.verify('sha256', signed, { key: pub, dsaEncoding: 'der' }, sig);
                BIO_CHALLENGES.delete(name);   // 1회성
                if (!ok) return cb(new Error('생체인증 검증에 실패했습니다.'));
                cb(null, true);
            } catch (ex) { cb(new Error('생체인증 처리 오류')); }
        });
    } catch (ex) { cb(new Error('생체인증 처리 오류')); }
}
// 결제 비밀번호 상태
app.get('/api/pay/pin/status', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    db.get(`SELECT pay_pin_hash, pay_pin_fail FROM users WHERE name=?`, [me], (e, u) => res.json({ hasPin: !!(u && u.pay_pin_hash), locked: !!(u && (u.pay_pin_fail || 0) >= 5) }));
});
// 결제 비밀번호 설정/변경(기존 있으면 현재 비번 확인)
app.post('/api/pay/pin/set', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const pin = String(req.body.pin || ''); const cur = String(req.body.currentPin || '');
    if (!/^\d{6}$/.test(pin)) return res.status(400).json({ error: '결제 비밀번호는 숫자 6자리입니다.' });
    db.get(`SELECT pay_pin_hash FROM users WHERE name=?`, [me], (e, u) => {
        if (e || !u) return res.status(500).json({ error: '사용자 조회 실패' });
        if (u.pay_pin_hash && !_verifyPin(cur, u.pay_pin_hash)) return res.status(401).json({ error: '기존 결제 비밀번호가 올바르지 않습니다.' });
        db.run(`UPDATE users SET pay_pin_hash=?, pay_pin_fail=0 WHERE name=?`, [_makePinHash(pin), me], () => res.json({ ok: true }));
    });
});
// 🔓 결제 비밀번호 '재설정' — 잊어버렸을 때 '계정 로그인 비밀번호'로 본인확인 후 새 PIN 설정(잠금도 해제).
//   세션(requireUser) 자체가 본인확인이므로, 계정 비번이 저장돼 있으면 그 비번을 검증하고, 저장된 비번이 없는 계정(관리자 등)은 세션만으로 허용.
app.post('/api/pay/pin/reset', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const pin = String(req.body.pin || ''); const acct = String(req.body.password || '');
    if (!/^\d{6}$/.test(pin)) return res.status(400).json({ error: '결제 비밀번호는 숫자 6자리입니다.' });
    db.get(`SELECT password FROM users WHERE name=?`, [me], (e, u) => {
        if (e || !u) return res.status(500).json({ error: '사용자 조회 실패' });
        const hasAcctPw = !!(u.password && String(u.password).length);
        if (hasAcctPw && !verifyPassword(acct, u.password)) return res.status(401).json({ error: '계정 비밀번호가 올바르지 않습니다.' });
        db.run(`UPDATE users SET pay_pin_hash=?, pay_pin_fail=0 WHERE name=?`, [_makePinHash(pin), me], () => res.json({ ok: true }));
    });
});
// 🫆 생체인증 상태 / 등록(WebAuthn 플랫폼 인증기)
app.get('/api/pay/bio/status', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    db.get(`SELECT COUNT(*) c FROM webauthn_creds WHERE userName=?`, [me], (e, r) => res.json({ enabled: !!(r && r.c), rpId: _bioRpId() }));
});
app.post('/api/pay/bio/register-challenge', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    res.json({ challenge: _bioSetChallenge(me), rpId: _bioRpId(), userId: Buffer.from(me).toString('base64url'), userName: me });
});
app.post('/api/pay/bio/register', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const { credId, publicKey, clientDataJSON } = req.body || {};
    if (!credId || !publicKey || !clientDataJSON) return res.status(400).json({ error: '등록 정보가 부족합니다.' });
    const issued = _bioGetChallenge(me);
    try {
        const cd = JSON.parse(Buffer.from(String(clientDataJSON), 'base64').toString('utf8'));
        if (cd.type !== 'webauthn.create' || !issued || cd.challenge !== issued || cd.origin !== _bioOrigin()) return res.status(400).json({ error: '생체인증 등록 검증 실패' });
    } catch (_) { return res.status(400).json({ error: '등록 데이터 오류' }); }
    BIO_CHALLENGES.delete(me);
    db.run(`INSERT INTO webauthn_creds (userName, credId, publicKey, created_at) VALUES (?,?,?,?) ON CONFLICT(credId) DO UPDATE SET publicKey=excluded.publicKey`,
        [me, String(credId), String(publicKey), new Date().toISOString()], (e) => e ? res.status(500).json({ error: e.message }) : res.json({ ok: true }));
});
app.post('/api/pay/bio/auth-challenge', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    db.all(`SELECT credId FROM webauthn_creds WHERE userName=?`, [me], (e, rows) => {
        if (e || !rows || !rows.length) return res.status(400).json({ error: '등록된 생체인증이 없습니다.', needRegister: true });
        res.json({ challenge: _bioSetChallenge(me), rpId: _bioRpId(), allowCredentials: rows.map(r => r.credId) });
    });
});
app.post('/api/pay/bio/remove', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    db.run(`DELETE FROM webauthn_creds WHERE userName=?`, [me], () => res.json({ ok: true }));
});
// 간편결제: 저장카드 + (결제PIN 또는 생체인증)으로 주문 결제(원탭). 금액은 서버가 주문에서 강제.
app.post('/api/pg/quickpay', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const orderId = Number(req.body.orderId) || 0; const billingId = Number(req.body.billingId) || 0;
    if (!orderId || !billingId) return res.status(400).json({ error: '주문/카드 정보가 없습니다.' });
    // 주문 결제 실행(인증 통과 후 공통)
    const _charge = () => {
        db.get(`SELECT o.*, p.name AS pName FROM product_orders o LEFT JOIN products p ON p.id=o.productId WHERE o.id=?`, [orderId], (oe, ord) => {
            if (oe || !ord) return res.status(404).json({ error: '주문을 찾을 수 없습니다.' });
            if (ord.buyer !== me) return res.status(403).json({ error: '본인 주문만 결제할 수 있습니다.' });
            if (ord.status === 'approved') return res.json({ ok: true, already: true });
            if (!['awaiting_payment', 'pending'].includes(ord.status)) return res.status(409).json({ error: '결제 가능 상태가 아닙니다.' });
            db.get(`SELECT id FROM billing_keys WHERE id=? AND owner=? AND status='active'`, [billingId, me], (be, bk) => {
                if (be || !bk) return res.status(404).json({ error: '유효한 결제 카드가 없습니다.' });
                _requireSellerMid(ord.seller, (blocked) => { if (blocked) return res.status(409).json({ error: blocked });
                _billingCharge({ billingId, amount: ord.amount, orderId, goodsName: ord.pName || '주문결제', seller: ord.seller }, (ce, out) => {
                    if (ce) return res.status(502).json({ error: ce.message });
                    res.json({ ok: true, amount: (out && out.amount) || ord.amount, approvalNo: out && out.approvalNo, tid: out && out.tid });
                }); });
            });
        });
    };
    // 인증: 생체(bio) 우선, 없으면 PIN
    if (req.body.bio) {
        return _verifyBioAssertion(me, req.body.bio, (err) => { if (err) return res.status(401).json({ error: err.message }); _charge(); });
    }
    const pin = String(req.body.pin || '');
    db.get(`SELECT pay_pin_hash, pay_pin_fail FROM users WHERE name=?`, [me], (ue, u) => {
        if (ue || !u) return res.status(500).json({ error: '사용자 조회 실패' });
        if (!u.pay_pin_hash) return res.status(400).json({ error: '결제 비밀번호가 설정되지 않았습니다.', needPin: true });
        if ((u.pay_pin_fail || 0) >= 5) return res.status(423).json({ error: '결제 비밀번호 5회 오류로 잠겼습니다. 비밀번호를 재설정해 주세요.', locked: true });
        if (!_verifyPin(pin, u.pay_pin_hash)) {
            db.run(`UPDATE users SET pay_pin_fail=COALESCE(pay_pin_fail,0)+1 WHERE name=?`, [me]);
            return res.status(401).json({ error: '결제 비밀번호가 올바르지 않습니다.', remain: Math.max(0, 4 - (u.pay_pin_fail || 0)) });
        }
        db.run(`UPDATE users SET pay_pin_fail=0 WHERE name=?`, [me]);
        _charge();
    });
});
// 🧪 [시뮬레이터 결제창] kicc_mode=sim 에서 _pgKiccRegister가 가리키는 가짜 KICC 결제창. 승인/취소 버튼으로 실제 KICC UI를 대체.
app.get('/api/pg/kicc/sim', (req, res) => {
    const moid = String(req.query.moid || ''); const amount = Number(req.query.amount) || 0; const g = String(req.query.g || '결제');
    const pm = String(req.query.pm || '00'); const isBilling = (pm === '81');   // 81 = 정기결제 카드등록(빌링키)
    const ret = PG_PUBLIC_BASE + '/api/pg/kicc/return';
    const noUrl = ret + '?resCd=USER_CANCEL&resMsg=' + encodeURIComponent('사용자 취소') + '&shopOrderNo=' + encodeURIComponent(moid);
    const esc = s => String(s).replace(/[<>&"]/g, c => ({ '<': '&lt;', '>': '&gt;', '&': '&amp;', '"': '&quot;' }[c]));
    const title = isBilling ? '정기결제 카드 등록' : '카드 결제';
    const okLabel = isBilling ? '이 카드 등록하기' : (amount.toLocaleString() + '원 결제하기');
    res.set('Content-Type', 'text/html; charset=utf-8').send(
        '<!doctype html><html lang="ko"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">'
        + '<body style="font-family:system-ui,sans-serif;margin:0;background:#f1f5f9;min-height:100vh;">'
        + '<div style="max-width:380px;margin:0 auto;padding:18px 16px 40px;">'
        + '<div style="background:#fff7ed;border:1px solid #fed7aa;color:#9a3412;border-radius:10px;padding:8px 12px;font-size:12px;font-weight:700;margin-bottom:14px;">🧪 시뮬레이터(TEST) — 실제 카드 청구 없음. 아무 숫자나 입력해도 됩니다.</div>'
        + '<div style="background:#fff;border-radius:16px;padding:22px;box-shadow:0 12px 40px rgba(0,0,0,.1);">'
        + '<div style="font-size:12px;color:#2563eb;font-weight:800;letter-spacing:1px;margin-bottom:4px;">KICC 결제창</div>'
        + '<div style="font-size:18px;font-weight:900;margin-bottom:2px;">' + title + '</div>'
        + '<div style="font-size:13px;color:#64748b;margin-bottom:' + (isBilling ? '4px' : '2px') + ';">' + esc(g) + '</div>'
        + (isBilling
            ? '<div style="font-size:13px;color:#475569;margin:6px 0 16px;">이 카드를 등록하면 다음부터 자동으로 결제됩니다.</div>'
            : '<div style="font-size:28px;font-weight:900;margin:8px 0 16px;">' + amount.toLocaleString() + '<span style="font-size:15px;font-weight:700;">원</span></div>')
        + '<label style="font-size:12px;font-weight:700;color:#475569;">카드번호</label>'
        + '<input id="cn" inputmode="numeric" placeholder="0000 0000 0000 0000" style="width:100%;padding:12px;font-size:16px;border:1px solid #e2e8f0;border-radius:10px;margin:5px 0 12px;box-sizing:border-box;letter-spacing:1px;">'
        + '<div style="display:flex;gap:10px;">'
        + '<div style="flex:1;"><label style="font-size:12px;font-weight:700;color:#475569;">유효기간(MM/YY)</label><input id="ex" inputmode="numeric" placeholder="MM/YY" style="width:100%;padding:12px;font-size:16px;border:1px solid #e2e8f0;border-radius:10px;margin-top:5px;box-sizing:border-box;"></div>'
        + '<div style="flex:1;"><label style="font-size:12px;font-weight:700;color:#475569;">비밀번호 앞2자리</label><input id="pw" type="password" inputmode="numeric" maxlength="2" placeholder="••" style="width:100%;padding:12px;font-size:16px;border:1px solid #e2e8f0;border-radius:10px;margin-top:5px;box-sizing:border-box;"></div>'
        + '</div>'
        + '<div id="err" style="color:#dc2626;font-size:12px;margin-top:8px;display:none;"></div>'
        + '<button id="ok" style="width:100%;padding:14px;border:0;border-radius:10px;background:#2563eb;color:#fff;font-weight:800;font-size:15px;cursor:pointer;margin-top:16px;">' + okLabel + '</button>'
        + '<button id="no" style="width:100%;padding:11px;border:0;border-radius:10px;background:transparent;color:#64748b;font-weight:700;cursor:pointer;margin-top:6px;">취소</button>'
        + '</div></div>'
        + '<script>'
        + 'var RET=' + JSON.stringify(ret) + ',MOID=' + JSON.stringify(moid) + ',AMT=' + JSON.stringify(String(amount)) + ',NO=' + JSON.stringify(noUrl) + ';'
        + 'var cn=document.getElementById("cn"),ex=document.getElementById("ex"),pw=document.getElementById("pw"),err=document.getElementById("err");'
        + 'cn.addEventListener("input",function(){var v=cn.value.replace(/\\D/g,"").slice(0,16);cn.value=(v.match(/.{1,4}/g)||[]).join(" ");});'
        + 'ex.addEventListener("input",function(){var v=ex.value.replace(/\\D/g,"").slice(0,4);ex.value=v.length>2?(v.slice(0,2)+"/"+v.slice(2)):v;});'
        + 'pw.addEventListener("input",function(){pw.value=pw.value.replace(/\\D/g,"").slice(0,2);});'
        + 'document.getElementById("ok").onclick=function(){var d=cn.value.replace(/\\D/g,"");if(d.length<12){err.textContent="카드번호를 입력하세요(아무 숫자 12자리 이상).";err.style.display="block";cn.focus();return;}if(ex.value.replace(/\\D/g,"").length<4){err.textContent="유효기간(MM/YY)을 입력하세요.";err.style.display="block";ex.focus();return;}if(pw.value.length<2){err.textContent="비밀번호 앞 2자리를 입력하세요.";err.style.display="block";pw.focus();return;}var last4=d.slice(-4);var authId="SIM~"+MOID+"~"+AMT+"~"+last4;location.href=RET+"?resCd=0000&authorizationId="+encodeURIComponent(authId)+"&shopOrderNo="+encodeURIComponent(MOID);};'
        + 'document.getElementById("no").onclick=function(){location.href=NO;};'
        + '</script></body></html>');
});
// ⚙️ [관리자] PG 설정 조회/전환 — DB 직접편집 없이 mock↔kicc, test/sim/live, mid/api_base 변경. 🔐 비밀키(KICC_LICENSE_KEY)는 env 전용이라 여기서 다루지 않음.
app.get('/api/admin/pg/config', (req, res) => {
    if (!requireAdmin(req, res)) return;
    res.json({ pg_provider: PG_PROVIDER, kicc_mode: KICC_MODE, kicc_mid: KICC_MID, kicc_api_base: KICC_API_BASE_CFG, api_base_effective: _kiccApiBase(), sim: _kiccIsSim(), has_license_key: !!_kiccLicenseKey(), allowed_card_issuers: ALLOWED_CARD_ISSUERS, kicc_display_mode: KICC_DISPLAY_MODE, display_mode_effective: _kiccDisplayModeEffective() });
});
app.post('/api/admin/pg/config', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const allow = ['pg_provider', 'kicc_mode', 'kicc_mid', 'kicc_api_base', 'allowed_card_issuers', 'kicc_display_mode'];
    const entries = Object.entries(req.body || {}).filter(([k]) => allow.includes(k)).map(([k, v]) => {
        let s = String(v == null ? '' : v).trim();
        if (k === 'kicc_display_mode') s = ['auto', 'iframe', 'redirect', 'popup'].includes(s.toLowerCase()) ? s.toLowerCase() : 'auto';
        return [k, s];
    });
    if (!entries.length) return res.status(400).json({ error: '변경할 항목이 없습니다.' });
    let n = 0; entries.forEach(([k, v]) => db.run(`INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value`, [k, v], () => {
        if (++n === entries.length) { loadPgMode(); setTimeout(() => res.json({ ok: true, pg_provider: PG_PROVIDER, kicc_mode: KICC_MODE, kicc_mid: KICC_MID, kicc_api_base: KICC_API_BASE_CFG, sim: _kiccIsSim(), allowed_card_issuers: ALLOWED_CARD_ISSUERS, kicc_display_mode: KICC_DISPLAY_MODE, display_mode_effective: _kiccDisplayModeEffective() }), 200); }
    }));
});
// 🔎 [공개] 로그인 사용자용 결제 가용성 플래그 — 비밀값 없음. 정기결제/구독 UI 노출 판단용.
app.get('/api/pg/public-config', async (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const oid = Number(req.query.orderId) || 0; let direct = false;   // 이 주문이 가맹점 MID로 나가는지(저장 카드를 숨긴다)
    if (oid && KICC_OWN) { try { const [o] = await _dbAll(`SELECT seller FROM product_orders WHERE id=? AND buyer=?`, [oid, me]); const w = o ? await _ownAcct(o.seller) : {}; direct = !!(w.a || w.error); } catch (_) {} }
    res.json({ own: KICC_OWN && PG_PROVIDER === 'kicc', direct, provider: PG_PROVIDER, billingEnabled: PG_PROVIDER === 'kicc', sim: _kiccIsSim(), allowedIssuers: ALLOWED_CARD_ISSUERS, allowedLabel: _allowedIssuersLabel(), displayMode: _kiccDisplayModeEffective() });
});
// 💸 [관리자] 정산 자동지급 설정 — auto_payout_enabled(ON/OFF, 기본 OFF) + bank_provider(mock|openbanking|firmbanking).
app.get('/api/admin/payout/config', (req, res) => {
    if (!requireAdmin(req, res)) return;
    res.json({ auto_payout_enabled: AUTO_PAYOUT_ENABLED, bank_provider: BANK_PROVIDER,
        has_openbanking_key: !!(process.env.OPENBANKING_CLIENT_ID && process.env.OPENBANKING_CLIENT_SECRET),
        has_firmbanking_key: !!process.env.FIRMBANKING_ENDPOINT,
        // 🔎 안전장치 가동 여부(값이 아니라 '설정됨'만 노출) — 운영자가 오지급/중복이체 방어 상태를 화면에서 확인.
        has_firmbanking_verify: !!process.env.FIRMBANKING_VERIFY_ENDPOINT,
        has_firmbanking_status: !!process.env.FIRMBANKING_STATUS_ENDPOINT,
        firm_max_amount: Math.round(Number(process.env.FIRMBANKING_MAX_AMOUNT || 0)),
        firm_daily_limit: Math.round(Number(process.env.FIRMBANKING_DAILY_LIMIT || 0)) });
});
app.post('/api/admin/payout/config', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const out = {};
    if (req.body.auto_payout_enabled !== undefined) out.auto_payout_enabled = (req.body.auto_payout_enabled === true || String(req.body.auto_payout_enabled) === '1' || String(req.body.auto_payout_enabled) === 'true') ? '1' : '0';
    if (req.body.bank_provider !== undefined) { const p = String(req.body.bank_provider).trim(); out.bank_provider = ['wallet', 'mock', 'openbanking', 'firmbanking'].includes(p) ? p : 'wallet'; }
    const entries = Object.entries(out);
    if (!entries.length) return res.status(400).json({ error: '변경할 항목이 없습니다.' });
    let n = 0; entries.forEach(([k, v]) => db.run(`INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value`, [k, v], () => {
        if (++n === entries.length) { loadPgMode(); setTimeout(() => res.json({ ok: true, auto_payout_enabled: AUTO_PAYOUT_ENABLED, bank_provider: BANK_PROVIDER }), 200); }
    }));
});
// 💸 [관리자] 정산 지급 내역 조회 — 상태/월 필터. 실패분 재시도 대상 확인용.
app.get('/api/admin/payouts', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const status = String(req.query.status || '').trim();
    let where = '1=1'; const params = [];
    // status는 'failed' 또는 'failed,requested'처럼 쉼표 다중 지정 가능(실패+미확정을 한 화면에 모아 보기 위함).
    const sts = status ? status.split(',').map(x => x.trim()).filter(Boolean) : [];
    if (sts.length === 1) { where += ' AND status=?'; params.push(sts[0]); }
    else if (sts.length > 1) { where += ` AND status IN (${sts.map(() => '?').join(',')})`; params.push(...sts); }
    db.all(`SELECT * FROM payouts WHERE ${where} ORDER BY id DESC LIMIT 500`, params, (e, rows) => {
        if (e) return res.status(500).json({ error: e.message });
        res.json((rows || []).map(r => {
            let items = []; try { items = JSON.parse(r.items || '[]'); } catch (_) {}
            // 🏷 실패 유형코드 → 운영자용 라벨/안내/재시도 가능여부. (코드 없는 과거 기록은 재시도 허용)
            const fi = r.fail_code ? _firmFailInfo(r.fail_code) : null;
            return Object.assign({}, r, { itemsObj: items, failLabel: fi ? fi.label : null, failHint: fi ? fi.hint : null, retryable: fi ? fi.retry : true });
        }));
    });
});
// 💸 [관리자] 실패한 이체 재시도 — 에스크로 재차감 없이 이체만 재전송(멱등: 이미 paid면 스킵).
app.post('/api/admin/payout/retry', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const id = Number(req.body.id) || 0;
    if (!id) return res.status(400).json({ error: 'payout id가 없습니다.' });
    db.get(`SELECT * FROM payouts WHERE id=?`, [id], async (e, p) => {
        if (e || !p) return res.status(404).json({ error: '지급 기록을 찾을 수 없습니다.' });
        if (p.status === 'paid') return res.json({ ok: true, already: true, status: 'paid' });
        // 🚧 재시도해도 결과가 같은 유형(계좌오류·예금주불일치·거래중지·설정/권한)과 '결과 불명'(중복이체 위험)은 막는다.
        //    운영자가 계약처 거래조회로 실제 상태를 확인한 뒤에만 force:true로 강행할 수 있다.
        const prevInfo = p.fail_code ? _firmFailInfo(p.fail_code) : null;
        const force = (req.body.force === true || String(req.body.force) === 'true');
        if (prevInfo && !prevInfo.retry && !force) {
            return res.status(409).json({ error: '[' + prevInfo.label + '] 재시도로는 해결되지 않습니다. ' + prevInfo.hint, failCode: p.fail_code, failLabel: prevInfo.label, hint: prevInfo.hint, retryable: false });
        }
        if (BANK_PROVIDER === 'mock') { db.run(`UPDATE payouts SET status='paid', paid_at=?, fail_reason=NULL, fail_code=NULL WHERE id=?`, [new Date().toISOString(), id]); return res.json({ ok: true, status: 'paid', mock: true }); }
        if (BANK_PROVIDER === 'wallet') { db.run(`UPDATE users SET balance = balance + ? WHERE name = ?`, [p.amount, p.seller]); db.run(`UPDATE payouts SET status='paid', paid_at=?, fail_reason=NULL, fail_code=NULL WHERE id=?`, [new Date().toISOString(), id]); return res.json({ ok: true, status: 'paid', wallet: true }); }
        try {
            const tr = await _bankTransfer({ bank: p.bank, account: p.account, holder: p.accountHolder, amount: p.amount, memo: 'Alpha K 정산 ' + (p.month || '') + ' 재시도', payoutId: id });
            const st = tr.ok ? 'paid' : 'failed';
            const fc = tr.ok ? null : (tr.code || 'UNKNOWN');
            db.run(`UPDATE payouts SET status=?, transfer_ref=?, fail_reason=?, fail_code=?, paid_at=? WHERE id=?`, [st, tr.ref || p.transfer_ref || null, tr.ok ? null : (tr.error || '이체 실패'), fc, tr.ok ? new Date().toISOString() : null, id]);
            const fi2 = fc ? _firmFailInfo(fc) : null;
            res.json({ ok: tr.ok, status: st, error: tr.ok ? null : tr.error, failCode: fc, failLabel: fi2 ? fi2.label : null, hint: fi2 ? fi2.hint : null, retryable: fi2 ? fi2.retry : true });
        } catch (ex) { const msg = String((ex && ex.message) || ex).slice(0, 200); db.run(`UPDATE payouts SET status='failed', fail_reason=?, fail_code='UNKNOWN' WHERE id=?`, [msg, id]); res.status(502).json({ ok: false, status: 'failed', error: msg, failCode: 'UNKNOWN', retryable: true }); }
    });
});
// 💰 [에스크로] 자금이 귀속되는 Admin 계정(첫 관리자, 기본 hi840508). 구매 대금 보관·정산 지급의 주체.
function _adminAccount() { const a = ADMIN_USERS.values().next().value; return a || 'hi840508'; }
function requireAdmin(req, res) {
    const me = authUser(req);
    if (!me) { res.status(401).json({ error: '로그인이 필요합니다.' }); return null; }
    if (!isAdminName(me)) { res.status(403).json({ error: '관리자 권한이 필요합니다.' }); return null; }
    return me;
}
// 👥 영업 관리(매출/세금계산서) 공용 가드 — 관리자는 전체, 상점주(비관리자)는 '본인 상점(seller=me)'만 조회 가능.
//   반환 {me, isAdmin}. 비관리자는 호출부에서 seller=me 스코프를 강제해야 한다(데이터 확대 금지).
function reqAdminOrOwner(req, res) {
    const me = authUser(req);
    if (!me) { res.status(401).json({ error: '로그인이 필요합니다.' }); return null; }
    return { me, isAdmin: isAdminName(me) };
}

// 🔐 비밀번호 해시 — 내장 crypto.scrypt(외부 의존성 없음). 형식: "scrypt$<salt>$<hash>".
//   레거시 평문 비밀번호도 verifyPassword가 허용(로그인 성공 시 해시로 자동 업그레이드) → 기존 회원 잠김 없음.
function hashPassword(pw) {
    const salt = crypto.randomBytes(16).toString('hex');
    const h = crypto.scryptSync(String(pw == null ? '' : pw), salt, 32).toString('hex');
    return 'scrypt$' + salt + '$' + h;
}
function isHashed(stored) { return typeof stored === 'string' && stored.startsWith('scrypt$'); }
function verifyPassword(pw, stored) {
    if (stored == null) return false;
    const s = String(stored);
    if (s.startsWith('scrypt$')) {
        const parts = s.split('$'); if (parts.length !== 3) return false;
        let calc; try { calc = crypto.scryptSync(String(pw == null ? '' : pw), parts[1], 32).toString('hex'); } catch (_) { return false; }
        const a = Buffer.from(parts[2], 'hex'), b = Buffer.from(calc, 'hex');
        return a.length === b.length && crypto.timingSafeEqual(a, b);
    }
    return s === String(pw == null ? '' : pw);   // 레거시 평문
}
// 로그인 성공 시 레거시 평문을 해시로 승격
function upgradePasswordIfLegacy(name, stored, plain) {
    if (!isHashed(stored)) { try { db.run(`UPDATE users SET password = ? WHERE name = ?`, [hashPassword(plain), name], () => {}); } catch (_) {} }
}
// 반환 사용자 객체에서 비밀번호 필드 제거(클라이언트로 유출 금지)
function stripPwd(u) { if (u && typeof u === 'object') { const c = Object.assign({}, u); delete c.password; return c; } return u; }

// 🚀 [v8+] Admin 비밀번호 헬퍼 — DB의 settings.admin_password 사용 (초기값 'mars')
function getAdminPassword(cb) {
    db.get(`SELECT value FROM settings WHERE key = 'admin_password'`, [], (err, row) => {
        cb((row && row.value) || 'mars');
    });
}
// adminSecret 검증 미들웨어 대용 — 'mars'(레거시) 또는 현재 설정된 비밀번호 모두 허용
function verifyAdminSecret(secret, cb) {
    getAdminPassword((pw) => cb(secret === pw));   // ⛔ 'mars' 레거시 백도어 제거(이 함수 자체도 현재 미사용 — 신원 기반 requireAdmin으로 대체)
}

// ===================== 🔐 암호화 보관(DB 백업·주민등록번호) =====================
// 열쇠는 DB·저장소와 떨어진 master_key.json 하나. 잃어버리면 백업과 주민등록번호를 되살릴 수 없다.
const MASTER_KEY_PATH = path.join(__dirname, 'master_key.json');
let _masterKey = null;
function _masterKeyBuf(){
    if (_masterKey) return _masterKey;
    if (!fs.existsSync(MASTER_KEY_PATH)) { fs.writeFileSync(MASTER_KEY_PATH, JSON.stringify({ created: new Date().toISOString(), key: crypto.randomBytes(32).toString('hex') }), { mode: 0o600, flag: 'wx' }); console.log('🔐 암호화 열쇠를 새로 만들었습니다 — 사본을 따로 보관하세요'); }
    const k = Buffer.from(String(JSON.parse(fs.readFileSync(MASTER_KEY_PATH, 'utf8')).key || ''), 'hex'); if (k.length !== 32) throw new Error('master_key.json 형식 오류'); return _masterKey = k;
}
const _subKey = (label) => Buffer.from(crypto.hkdfSync('sha256', _masterKeyBuf(), 'alphak', label, 32));
// 형식: 'AKE1' + iv(12) + tag(16) + 암호문 (AES-256-GCM)
function _sealBuf(buf, label){ const iv = crypto.randomBytes(12), c = crypto.createCipheriv('aes-256-gcm', _subKey(label), iv), ct = Buffer.concat([c.update(buf), c.final()]); return Buffer.concat([Buffer.from('AKE1'), iv, c.getAuthTag(), ct]); }
function _openBuf(b, label){ if (b.subarray(0, 4).toString() !== 'AKE1') throw new Error('암호화 형식이 아닙니다'); const d = crypto.createDecipheriv('aes-256-gcm', _subKey(label), b.subarray(4, 16)); d.setAuthTag(b.subarray(16, 32)); return Buffer.concat([d.update(b.subarray(32)), d.final()]); }
const _sealText = (t, label) => _sealBuf(Buffer.from(String(t)), label).toString('base64');
const _openText = (t, label) => _openBuf(Buffer.from(String(t), 'base64'), label).toString('utf8');

// ===================== 💾 [항목1] DB 자동 백업 → R2(backup/) =====================
// ⚠️ 이 버킷은 공개 주소가 있다. 백업은 반드시 암호화해서만 올린다(열쇠 = 서버의 master_key.json, git 제외).
// earth_database_master.sqlite를 매일 1회(+부팅 2분 후) R2에 gzip 백업. R2 저장·egress 무료 → 비용 0.
// VACUUM INTO로 일관성 있는 스냅샷 생성(라이브 DB 안전) → gzip → PutObject. 30일 초과 백업 자동 삭제.
let _lastDbBackup = { at: 0, key: '', ok: false, err: '' };
function backupDatabaseToR2(cb) {
    cb = cb || function () {};
    if (!_r2) { console.warn('💾 DB백업 스킵: R2 미설정'); _lastDbBackup = { at: Date.now(), key: '', ok: false, err: 'R2 미설정' }; return cb(new Error('R2 미설정')); }
    try {
        const zlib = require('zlib');
        const { PutObjectCommand } = require('@aws-sdk/client-s3');
        const d = new Date();
        const pad = n => String(n).padStart(2, '0');
        const ts = `${d.getFullYear()}${pad(d.getMonth() + 1)}${pad(d.getDate())}_${pad(d.getHours())}${pad(d.getMinutes())}${pad(d.getSeconds())}`;
        const tmp = path.join(__dirname, `._dbbak_${ts}.sqlite`);
        try { fs.rmSync(tmp, { force: true }); } catch (_) {}
        db.run(`VACUUM INTO ?`, [tmp], (err) => {
            if (err) { console.error('💾 DB백업 VACUUM 실패:', err.message); _lastDbBackup = { at: Date.now(), key: '', ok: false, err: err.message }; return cb(err); }
            try {
                const raw = fs.readFileSync(tmp);
                const gz = _sealBuf(zlib.gzipSync(raw), 'backup');   // 암호화 실패 시 아래 catch — 평문은 올리지 않는다
                const key = `backup/earth_${ts}.sqlite.gz.enc`;
                _r2.client.send(new PutObjectCommand({ Bucket: _r2.bucket, Key: key, Body: gz, ContentType: 'application/octet-stream', CacheControl: 'private, no-store' }))
                    .then(() => {
                        _lastDbBackup = { at: Date.now(), key, ok: true, err: '' };
                        console.log(`💾 DB 백업 완료 → R2 ${key} (압축 ${(gz.length / 1048576).toFixed(2)}MB / 원본 ${(raw.length / 1048576).toFixed(2)}MB)`);
                        pruneOldDbBackups();
                        cb(null, key);
                    })
                    .catch(e => { console.error('💾 DB백업 업로드 실패:', e && e.message); _lastDbBackup = { at: Date.now(), key: '', ok: false, err: (e && e.message) || 'upload' }; cb(e); })
                    .finally(() => { try { fs.rmSync(tmp, { force: true }); } catch (_) {} });
            } catch (e) { console.error('💾 DB백업 처리 오류:', e && e.message); try { fs.rmSync(tmp, { force: true }); } catch (_) {} _lastDbBackup = { at: Date.now(), key: '', ok: false, err: (e && e.message) || 'proc' }; cb(e); }
        });
    } catch (e) { console.error('💾 DB백업 오류:', e && e.message); cb(e); }
}
const DB_BACKUP_RETAIN_MS = 30 * 24 * 60 * 60 * 1000;   // 30일 보관
const DB_BACKUP_KEEP_MAX = 14;   // 💾 최대 보관 개수(최근 14개) — 재시작·잦은 백업으로 용량 폭증 방지
function pruneOldDbBackups() {
    if (!_r2) return;
    try {
        const { ListObjectsV2Command, DeleteObjectsCommand } = require('@aws-sdk/client-s3');
        const cutoff = Date.now() - DB_BACKUP_RETAIN_MS;
        const rx = /^backup\/earth_(\d{4})(\d{2})(\d{2})_(\d{2})(\d{2})(\d{2})\.sqlite\.gz\.enc$/;
        let token, all = [];
        const run = () => _r2.client.send(new ListObjectsV2Command({ Bucket: _r2.bucket, Prefix: 'backup/', ContinuationToken: token }))
            .then(out => {
                (out.Contents || []).forEach(o => {
                    const m = rx.exec(o.Key || '');
                    if (m) { const t = new Date(+m[1], +m[2] - 1, +m[3], +m[4], +m[5], +m[6]).getTime(); all.push({ Key: o.Key, t }); }
                });
                if (out.IsTruncated) { token = out.NextContinuationToken; return run(); }
                // 1) 30일 초과분  2) 최근 DB_BACKUP_KEEP_MAX개만 남기고 나머지(개수 초과) 삭제
                all.sort((a, b) => b.t - a.t);
                const toDel = [];
                all.forEach((o, idx) => { if (o.t < cutoff || idx >= DB_BACKUP_KEEP_MAX) toDel.push({ Key: o.Key }); });
                for (let i = 0; i < toDel.length; i += 1000) _r2.client.send(new DeleteObjectsCommand({ Bucket: _r2.bucket, Delete: { Objects: toDel.slice(i, i + 1000) } })).catch(() => {});
                if (toDel.length) console.log('💾 오래된/초과 DB백업 삭제:', toDel.length, '개 (보관 최대 ' + DB_BACKUP_KEEP_MAX + '개·30일)');
            }).catch(e => console.warn('DB백업 정리:', e && e.message));
        run();
    } catch (e) {}
}
// 💾 부팅 백업 — 오늘자 백업이 이미 있으면 스킵(재시작 남발 시 백업 폭증 방지). 없으면 1회 생성.
function bootBackupIfNeeded() {
    if (!_r2) return;
    try {
        const { ListObjectsV2Command } = require('@aws-sdk/client-s3');
        const d = new Date(); const pad = n => String(n).padStart(2, '0');
        const today = `${d.getFullYear()}${pad(d.getMonth() + 1)}${pad(d.getDate())}`;
        _r2.client.send(new ListObjectsV2Command({ Bucket: _r2.bucket, Prefix: 'backup/earth_' + today }))
            .then(out => { if ((out.Contents || []).some(o => /\.enc$/.test(o.Key))) { console.log('💾 오늘자 DB백업 존재 — 부팅 백업 스킵'); pruneOldDbBackups(); } else backupDatabaseToR2(); })
            .catch(() => backupDatabaseToR2());
    } catch (e) { backupDatabaseToR2(); }
}
setTimeout(bootBackupIfNeeded, 2 * 60 * 1000);
setInterval(() => backupDatabaseToR2(), 24 * 60 * 60 * 1000);

// 관리자 수동 백업/조회/복원용 — index.html 관리자 화면에서 호출
app.post('/api/admin/db-backup', (req, res) => {
    if (!requireAdmin(req, res)) return;
    backupDatabaseToR2((err, key) => {
        if (err) return res.status(500).json({ error: (err.message || '백업 실패') });
        res.json({ ok: true, key, at: _lastDbBackup.at });
    });
});
app.get('/api/admin/db-backups', (req, res) => {
    if (!requireAdmin(req, res)) return;
    if (!_r2) return res.json({ last: _lastDbBackup, items: [] });
    try {
        const { ListObjectsV2Command } = require('@aws-sdk/client-s3');
        const rx = /^backup\/earth_(\d{4})(\d{2})(\d{2})_(\d{2})(\d{2})(\d{2})\.sqlite\.gz\.enc$/;
        let token, items = [];
        const run = () => _r2.client.send(new ListObjectsV2Command({ Bucket: _r2.bucket, Prefix: 'backup/', ContinuationToken: token }))
            .then(out => {
                (out.Contents || []).forEach(o => {
                    const m = rx.exec(o.Key || '');
                    if (m) items.push({ key: o.Key, size: o.Size, at: new Date(+m[1], +m[2] - 1, +m[3], +m[4], +m[5], +m[6]).getTime() });
                });
                if (out.IsTruncated) { token = out.NextContinuationToken; return run(); }
                items.sort((a, b) => b.at - a.at);
                res.json({ last: _lastDbBackup, items });
            }).catch(e => res.status(500).json({ error: (e && e.message) || 'list 실패' }));
        run();
    } catch (e) { res.status(500).json({ error: (e && e.message) || 'list 오류' }); }
});
app.get('/api/admin/db-backup/download', (req, res) => {
    if (!requireAdmin(req, res)) return;
    if (!_r2) return res.status(400).json({ error: 'R2 미설정' });
    const key = String(req.query.key || '');
    if (!/^backup\/earth_\d{8}_\d{6}\.sqlite\.gz\.enc$/.test(key)) return res.status(400).json({ error: '잘못된 키' });
    const { GetObjectCommand } = require('@aws-sdk/client-s3');
    _r2.client.send(new GetObjectCommand({ Bucket: _r2.bucket, Key: key })).then(o => o.Body.transformToByteArray()).then(b => {
        const gz = _openBuf(Buffer.from(b), 'backup'); res.set({ 'Cache-Control': 'no-store', 'Content-Type': 'application/gzip' }); res.send(gz);   // 서버에서 풀어 관리자에게만 보낸다
    }).catch(e => res.status(500).json({ error: '백업을 열지 못했습니다: ' + ((e && e.message) || '') }));
});
app.get('/api/admin/r2-usage', (req, res) => {
    if (!requireAdmin(req, res)) return;
    _r2Usage((err, u) => { if (err) return res.status(500).json({ error: err.message || 'usage 실패' }); res.json(u); });
});
// 📊 회원별 클라우드 사용현황(미러 백업 사용량 + 구매/사용 용량) — 관리자 모니터링
app.get('/api/admin/cloud-usage', (req, res) => {
    if (!requireAdmin(req, res)) return;
    db.all(`SELECT userName AS name, COALESCE(SUM(size),0) AS mirrorBytes, COUNT(*) AS files FROM mirror_files GROUP BY userName`, [], (e, mrows) => {
        if (e) return res.status(500).json({ error: e.message });
        db.all(`SELECT name, purchasedBytes, usedBytes FROM cloud_storage`, [], (e2, crows) => {
            const map = {};
            const ensure = (n) => (map[n] = map[n] || { name: n, mirrorBytes: 0, files: 0, purchasedBytes: 0, usedBytes: 0 });
            (crows || []).forEach(c => { const m = ensure(c.name); m.purchasedBytes = c.purchasedBytes || 0; m.usedBytes = c.usedBytes || 0; });
            (mrows || []).forEach(r => { const m = ensure(r.name); m.mirrorBytes = r.mirrorBytes || 0; m.files = r.files || 0; });
            const users = Object.values(map).sort((a, b) => (b.mirrorBytes + b.usedBytes) - (a.mirrorBytes + a.usedBytes));
            res.json({
                free: CLOUD_FREE_BYTES, pricePerGB: CLOUD_PRICE_PER_GB, users,
                totalMirror: users.reduce((s, u) => s + u.mirrorBytes, 0),
                totalPurchased: users.reduce((s, u) => s + u.purchasedBytes, 0),
                totalUsed: users.reduce((s, u) => s + u.usedBytes, 0)
            });
        });
    });
});
// 🧹 특정 회원의 미러 백업 강제 정리 → mirror_files 삭제 + R2 오브젝트 삭제(용량 회수)
app.post('/api/admin/mirror-purge', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const userName = String(req.body.userName || '');
    if (!userName) return res.status(400).json({ error: 'userName 필요' });
    db.all(`SELECT key, size FROM mirror_files WHERE userName = ?`, [userName], (e, rows) => {
        if (e) return res.status(500).json({ error: e.message });
        const keys = (rows || []).map(r => r.key).filter(Boolean);
        const freed = (rows || []).reduce((s, r) => s + (r.size || 0), 0);
        db.run(`DELETE FROM mirror_files WHERE userName = ?`, [userName], (de) => {
            if (de) return res.status(500).json({ error: de.message });
            if (_r2 && keys.length) {
                try {
                    const { DeleteObjectsCommand } = require('@aws-sdk/client-s3');
                    for (let i = 0; i < keys.length; i += 1000) {
                        _r2.client.send(new DeleteObjectsCommand({ Bucket: _r2.bucket, Delete: { Objects: keys.slice(i, i + 1000).map(k => ({ Key: k })) } })).catch(() => {});
                    }
                } catch (_) {}
            }
            res.json({ ok: true, count: keys.length, freed });
        });
    });
});

// Admin 권한 비밀번호 확인 (활성화용)
app.post('/api/admin/verify-password', (req, res) => {
    if (rateLimitHit(req, res, 'admin-pw', 5)) return;   // 🔐 Admin 비번 오라클 무차별 방지(5회)
    getAdminPassword((pw) => {
        const ok = (req.body.password || '') === pw;
        if (ok) rateLimitReset(req, 'admin-pw'); else rateLimitFail(req, 'admin-pw');
        res.json({ ok });
    });
});
// Admin 권한 비밀번호 변경 (현재 비밀번호 확인 후)
app.post('/api/admin/change-password', (req, res) => {
    const { currentPassword, newPassword } = req.body;
    if(!newPassword || String(newPassword).length < 2) return res.status(400).json({ error: '새 비밀번호가 너무 짧습니다.' });
    getAdminPassword((pw) => {
        if((currentPassword || '') !== pw) return res.status(403).json({ error: '현재 Admin 비밀번호가 일치하지 않습니다.' });
        db.run(`UPDATE settings SET value = ? WHERE key = 'admin_password'`, [String(newPassword)], () => {
            res.json({ success: true });
        });
    });
});

app.post('/api/admin/db-reset', (req, res) => {
    if(!requireAdmin(req,res)) return;
    db.serialize(() => {
        const tables = ['users', 'friends', 'stores', 'products', 'transactions', 'chats', 'qr_checks', 'transfers', 'deposits', 'withdrawals', 'favorite_stores', 'refund_requests', 'product_orders', 'chat_rooms', 'product_reviews', 'merchant_apps', 'kicc_batches'];
        tables.forEach(t => db.run(`DROP TABLE IF EXISTS ${t}`));
        initTables(); res.json({ success: true });
    });
});

// 🔒 통합 뷰어 DRM: 생성 시 복호 키 위탁(서버 보관)
app.post('/api/viewer/register', (req, res) => {
    const me = requireUser(req, res); if (!me) return;   // \ud83d\udd10 \ub85c\uadf8\uc778 \ud544\uc218
    const { fileId, k, expiry, title } = req.body || {};
    if (!fileId || !k) return res.status(400).json({ error: 'fileId/k \ud544\uc694' });
    db.get(`SELECT boundUser, firstOpenedAt, creator FROM viewer_files WHERE fileId = ?`, [fileId], (e, prev) => {
        if (e) return res.status(500).json({ error: e.message });
        // \ud83d\udd10 \uc2e0\uaddc(creator null)\ub9cc \uc0c8\ub85c \ub4f1\ub85d, \uae30\uc874 \ud30c\uc77c\uc740 \uc6d0 \ub4f1\ub85d\uc790(creator)\ub9cc \ub36e\uc5b4\uc4f0\uae30 \uac00\ub2a5(\ud0c0\uc778 \ud0a4 \uad50\uccb4 \ucc28\ub2e8). creator\ub294 \uc138\uc158 \uc2e0\uc6d0\uc73c\ub85c \uac15\uc81c(\ubcf8\ubb38 creator \ubb34\uc2dc).
        if (prev && prev.creator && prev.creator !== me) return res.status(403).json({ error: '\uc774 \ubdf0\uc5b4 \ud30c\uc77c\uc758 \ub4f1\ub85d\uc790\ub9cc \uac31\uc2e0\ud560 \uc218 \uc788\uc2b5\ub2c8\ub2e4.' });
        db.run(`INSERT OR REPLACE INTO viewer_files (fileId,k,expiry,creator,title,boundUser,firstOpenedAt,createdAt) VALUES (?,?,?,?,?,?,?,?)`,
            [fileId, String(k), Number(expiry) || 0, (prev && prev.creator) || me, title || '', (prev && prev.boundUser) || null, (prev && prev.firstOpenedAt) || null, Date.now()],
            (err) => { if (err) return res.status(500).json({ error: err.message }); res.json({ ok: true }); });
    });
});
// 🔒 통합 뷰어 DRM: 열람 시 잠금해제 — 로그인 검증 + 만료 + 최초개봉 ID 바인딩 → 키 전달
app.post('/api/viewer/unlock', (req, res) => {
    const { fileId, userName, password } = req.body || {};
    if (!fileId || !userName) return res.status(400).json({ error: '\uc815\ubcf4 \ubd80\uc871' });
    const rec = (ok, reason) => db.run(`INSERT INTO viewer_opens (fileId,userName,at,ok,reason) VALUES (?,?,?,?,?)`, [fileId, userName, Date.now(), ok ? 1 : 0, reason || ''], () => {});
    db.get(`SELECT * FROM users WHERE name = ?`, [userName], (e, u) => {
        if (e) return res.status(500).json({ error: e.message });
        if (!u || !verifyPassword(password, u.password)) { rec(0, 'auth'); return res.status(401).json({ error: 'ID \ub610\ub294 \ube44\ubc00\ubc88\ud638\uac00 \uc62c\ubc14\ub974\uc9c0 \uc54a\uc2b5\ub2c8\ub2e4.' }); }
        upgradePasswordIfLegacy(u.name, u.password, password);
        db.get(`SELECT * FROM viewer_files WHERE fileId = ?`, [fileId], (e2, f) => {
            if (e2) return res.status(500).json({ error: e2.message });
            if (!f) { rec(0, 'noreg'); return res.status(404).json({ error: '\ub4f1\ub85d\ub418\uc9c0 \uc54a\uc740 \ubdf0\uc5b4 \ud30c\uc77c\uc785\ub2c8\ub2e4.' }); }
            const now = Date.now();
            if (f.expiry && now > f.expiry) { rec(0, 'expired'); return res.status(403).json({ error: '\uc5f4\ub78c \uae30\uac04\uc774 \ub9cc\ub8cc\ub418\uc5c8\uc2b5\ub2c8\ub2e4.', expired: true }); }
            if (f.boundUser && f.boundUser !== userName) { rec(0, 'bound'); return res.status(403).json({ error: '\uc774 \ud30c\uc77c\uc740 \ub2e4\ub978 \uacc4\uc815(' + f.boundUser + ')\uc5d0 \uc5f0\uacb0\ub418\uc5b4 \ub2e4\ub978 ID\ub85c\ub294 \uc5f4 \uc218 \uc5c6\uc2b5\ub2c8\ub2e4.', bound: true }); }
            if (!f.boundUser) db.run(`UPDATE viewer_files SET boundUser=?, firstOpenedAt=? WHERE fileId=?`, [userName, now, fileId], () => {});
            rec(1, f.boundUser ? 'open' : 'firstbind');
            res.json({ ok: true, k: f.k, boundUser: f.boundUser || userName, firstOpen: !f.boundUser });
        });
    });
});

app.post('/api/auth/verify', (req, res) => {
    if (rateLimitHit(req, res, 'login', 8)) return;   // 🔐 로그인 무차별 대입 방지(8회)
    db.get(`SELECT * FROM users WHERE name = ?`, [req.body.name], (err, row) => {
        if (err) return res.status(500).json({ error: err.message });
        if (row) {
            if (verifyPassword(req.body.password, row.password)) {
                rateLimitReset(req, 'login');
                upgradePasswordIfLegacy(row.name, row.password, req.body.password);
                const _tk = issueToken(row.name);
                _enforceSingleSession(row.name, _tk);   // 🔐 기존 로그인 자동 로그아웃(단일 세션)
                res.json({ exists: true, user: Object.assign(stripPwd(row), { isAdmin: isAdminName(row.name) }), token: _tk, mustChangePassword: !!row.force_pwd_change, isAdmin: isAdminName(row.name) });
            }
            else { rateLimitFail(req, 'login'); res.status(401).json({ exists: true, error: "비밀번호가 불일치합니다." }); }
        } else { rateLimitFail(req, 'login'); res.json({ exists: false }); }
    });
});

// 🚀 [v8+] ID 중복 검사
app.post('/api/auth/check-id', (req, res) => {
    const name = (req.body.name || '').trim();
    if(!name) return res.json({ available: false, reason: 'ID를 입력해 주세요.' });
    if(name.length < 3) return res.json({ available: false, reason: 'ID는 3자 이상이어야 합니다.' });
    if(!/^[a-zA-Z0-9_가-힣]{3,}$/.test(name)) return res.json({ available: false, reason: '영문/숫자/한글/언더바만 사용 가능합니다.' });
    db.get(`SELECT name FROM users WHERE name = ?`, [name], (err, row) => {
        if(err) return res.status(500).json({ error: err.message });
        if(row) return res.json({ available: false, reason: '이미 사용 중인 ID입니다.' });
        res.json({ available: true });
    });
});

app.post('/api/auth/logout', (req, res) => { revokeToken(req.headers['x-auth-token']); res.json({ success: true }); });

app.post('/api/auth/register', (req, res) => {
    const { name, password, realname, bank, account, phone, email, shipping_address, business_type, privacy_agreed, terms_agreed } = req.body;
    const license_no = String(req.body.license_no || '').trim();   // 면허(자격) 번호 — 이미지 업로드 대체
    // 🧾 세금계산서용 사업자 정보(선택 — 사업자는 발행 자동반영에 사용)
    const biz_no = _digits(req.body.biz_no || ''), biz_company = String(req.body.biz_company || ''), biz_ceo = String(req.body.biz_ceo || ''),
          biz_addr = String(req.body.biz_addr || ''), biz_industry = String(req.body.biz_industry || ''), biz_item = String(req.body.biz_item || ''),
          tax_email = String(req.body.tax_email || email || '');
    // 🔐 개인정보 수집·이용 동의(필수) — 미동의 시 가입 거부
    if(!privacy_agreed) return res.status(400).json({ error: '개인정보 수집·이용 동의가 필요합니다.' });
    // 📜 회원가입 동의서(서비스 이용약관) 동의(필수)
    if(!terms_agreed) return res.status(400).json({ error: '회원가입 동의서(서비스 이용약관) 동의가 필요합니다.' });
    // 🚀 의료·약무 관련 업종은 면허(자격) 번호 필수 + Admin 승인 대기
    const regulated = ['dental_lab', 'dental_clinic', 'medical', 'pharmacy', 'medical_wholesale'];
    const needsApproval = regulated.includes(business_type);
    if(needsApproval && license_no.replace(/[^0-9A-Za-z]/g,'').length < 4) return res.status(400).json({ error: '해당 업종은 면허(자격) 번호 입력이 필수입니다.' });
    // 🦷 거래처 등록 — 치과 기공소·치과 병의원 모두 '선택'. 입력한 항목만 이름+전화 쌍을 확인.
    // 거래처 = {name, phone(선택), addr(선택·동까지만)} 객체 배열. 구버전 문자열 배열도 호환.
    const partnerClinics = (Array.isArray(req.body.partner_clinics) ? req.body.partner_clinics : [])
        .map(x => {
            if (x && typeof x === 'object') return { name: String(x.name||'').trim(), phone: String(x.phone||'').trim(), addr: String(x.addr||'').trim() };
            return { name: String(x||'').trim(), phone: '', addr: '' };
        })
        .filter(c => c.name || c.phone);
    if(business_type === 'dental_lab' || business_type === 'dental_clinic'){
        if(partnerClinics.some(c => c.name && !c.phone)) return res.status(400).json({ error: '입력한 거래처의 전화번호를 입력해 주세요.' });
        if(partnerClinics.some(c => !c.name && c.phone)) return res.status(400).json({ error: '입력한 거래처의 이름을 입력해 주세요.' });
        // 최소 개수 요건 없음(선택)
    }
    // 💳 [KICC 가맹점 심사] 규제 업종(기공소 등)도 로그인은 허용 — 가입 즉시 approved로 두되 mid=null(심사중). MID 발급 전까지 '결제'만 제한.
    const approvalStatus = 'approved';
    const nowIso = new Date().toISOString();
    const privacyAgreedAt = nowIso;   // 동의 시각 기록(보관 근거)
    const termsAgreedAt = nowIso;      // 📜 이용약관 동의 시각

    // 💳 (선택) 카드 비밀번호 4자리 — 실 PG 대비 저장만(현재 미검증). 형식 안 맞으면 저장 안 함.
    const cardPwRaw = _digits(req.body.card_pw || ''); const cardPw = /^\d{4}$/.test(cardPwRaw) ? cardPwRaw : null;
    // 📷 인증서 이미지(사업자등록증·자격증) — 비공개 폴더에 저장, 파일 이름만 DB에 기록. 실패/형식오류는 무시(선택 항목).
    const _saveRegDoc = (b64, fname, kind) => {
        if(!b64) return null;
        try{ return _saveRegDocFile(b64, kind); }catch(e){ console.warn('가입 인증서 저장 실패:', e && e.message); return null; }
    };
    const licenseDocUrl = _saveRegDoc(req.body.license_doc_b64, req.body.license_doc_name, 'lic');
    const bizDocUrl = _saveRegDoc(req.body.biz_doc_b64, req.body.biz_doc_name, 'biz');
    // ⛔ 가입 축하금(10,000원) 정책 폐지 — 모든 신규 계정은 잔액 0으로 시작.
    db.run(`INSERT INTO users (name, password, realname, bank, account, balance, phone, email, shipping_address, business_type, license_no, approval_status, privacy_agreed_at, terms_agreed_at, biz_no, biz_company, biz_ceo, biz_addr, biz_industry, biz_item, tax_email, card_pw, partner_clinics, license_doc, biz_doc, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        [name, hashPassword(password), realname, bank, account, 0, phone || '', email || '', shipping_address || '', business_type || 'individual', license_no || null, approvalStatus, privacyAgreedAt, termsAgreedAt, biz_no, biz_company, biz_ceo, biz_addr, biz_industry, biz_item, tax_email, cardPw, JSON.stringify(partnerClinics), licenseDocUrl, bizDocUrl, nowIso], (err) => {
        if (err) return res.status(500).json({ error: "회원 ID 중복 또는 생성 에러" });
        try { _syncClinicsOnRegister(name); } catch (_) {}   // 🏥 다른 회원이 거래처로 적어둔 이 회원의 정보를 실제 가입정보로 업데이트+연결
        try { _autoFriendOnRegister(name); } catch (_) {}    // 🤝 이 회원을 거래처로 등록해 둔 상점/회원과 자동 친구 연결(미가입 거래처가 가입한 케이스)
        res.json({
            name, realname, bank, account,
            phone: phone || '', email: email || '', shipping_address: shipping_address || '',
            business_type: business_type || 'individual',
            approval_status: approvalStatus,
            balance: 0,
            profilePic: null,
            needsApproval: false,                 // 로그인 차단 안 함(심사 중에도 이용 가능, 결제만 제한)
            merchant_review: needsApproval,       // 💳 KICC 가맹점 심사 대상 여부 — 클라이언트가 '심사중/결제제한' 안내
            mid: null,
            token: issueToken(name),              // 가입 즉시 로그인
            isAdmin: isAdminName(name)
        });
    });
});

// 🚀 [v8+ / KICC] Admin: 가맹점 심사(MID 발급 대기) 회원 목록 — 규제 업종 & MID 미발급 & 미반려(+구버전 pending 호환)
app.get('/api/admin/pending-users', (req, res) => {
    if(!requireAdmin(req,res)) return;
    const reg = ['dental_lab','dental_clinic','medical','pharmacy','medical_wholesale'];
    const ph = reg.map(()=>'?').join(',');
    db.all(`SELECT name, realname, business_type, phone, email, license_no, license_doc, biz_doc,
                   biz_no, biz_company, biz_ceo, biz_addr, biz_industry, biz_item, bank, account,
                   shipping_address, mid, created_at, review_mailed, approval_status, approval_note,
                   m.status app_status, m.submitted_at app_submitted_at, m.note app_note
            FROM users LEFT JOIN merchant_apps m ON m.user = users.name
            WHERE ( (business_type IN (${ph}) AND IFNULL(mid,'')='' AND IFNULL(approval_status,'approved') != 'rejected')
                    OR approval_status = 'pending' OR (m.status IN ('submitted','returned','filing','filed') AND IFNULL(mid,'') IN ('','LEGACY')) )
            ORDER BY (IFNULL(m.status,'')='submitted') DESC, IFNULL(created_at,'') DESC, name`, reg, (err, rows) => {
        if(err) return res.status(500).json({ error: err.message });
        res.json((rows || []).map(u => { ['license_doc','biz_doc'].forEach(k => { if (!/^data:image\//.test(u[k] || '')) { const p = _docLocalPath(u[k]); u[k] = p ? path.extname(p) : ''; } }); return u; }));
    });
});

// 🚀 [v8+] Admin: 승인 / 반려
app.post('/api/admin/approve-user', (req, res) => {
    const { name, decision, note } = req.body;
    if(!requireAdmin(req,res)) return;
    if(!['approved', 'rejected'].includes(decision)) return res.status(400).json({ error: '잘못된 결정값' });
    db.run(`UPDATE users SET approval_status = ?, approval_note = ? WHERE name = ?`, [decision, note || '', name], function(err) {
        if(err) return res.status(500).json({ error: err.message });
        if(this.changes === 0) return res.status(404).json({ error: '회원을 찾을 수 없음' });
        if(decision === 'rejected') _dropRrn(name);
        // ⛔ 가입 축하금(10,000원) 정책 폐지 — 승인 시에도 지급 없음. 모든 계정 잔액 0 시작.
        res.json({ success: true, decision });
    });
});

// ============================================================================================
// 📄💳 [KICC 가맹점 심사] 회원 심사 PDF(사업자등록증·자격증 포함) + MID 발급(가입완료) + 심사 PDF 자동 이메일
// ============================================================================================
const KICC_REG_TYPES = ['dental_lab','dental_clinic','medical','pharmacy','medical_wholesale'];
function _setSetting(k, v){ db.run(`INSERT OR IGNORE INTO settings (key,value) VALUES (?, '')`, [k], () => { db.run(`UPDATE settings SET value=? WHERE key=?`, [String(v), k]); }); }

// 🔤 한글 폰트(나눔고딕·OFL) 자동 확보 — 서버 디스크에 1회 캐시(배포로 파일 안 보내도 됨)
const _KR_FONT_PATH = path.join(__dirname, '_nanumgothic.ttf');
let _krFontReady = (() => { try { return fs.existsSync(_KR_FONT_PATH) && fs.statSync(_KR_FONT_PATH).size > 50000; } catch(_) { return false; } })();
function _ensureKrFont(cb){
    if (_krFontReady) return cb(null, _KR_FONT_PATH);
    let https; try { https = require('https'); } catch(e){ return cb(e); }
    const urls = [
        'https://github.com/google/fonts/raw/main/ofl/nanumgothic/NanumGothic-Regular.ttf',
        'https://cdn.jsdelivr.net/gh/google/fonts/ofl/nanumgothic/NanumGothic-Regular.ttf'
    ];
    let idx = 0;
    const tryOne = () => {
        if (idx >= urls.length) return cb(new Error('한글 폰트 다운로드 실패'));
        const url = urls[idx++];
        const get = (u, redirs) => {
            https.get(u, (resp) => {
                if (resp.statusCode >= 300 && resp.statusCode < 400 && resp.headers.location && redirs < 5) { resp.resume(); return get(resp.headers.location, redirs+1); }
                if (resp.statusCode !== 200) { resp.resume(); return tryOne(); }
                const chunks = []; resp.on('data', d => chunks.push(d));
                resp.on('end', () => { try { const b = Buffer.concat(chunks); if (b.length < 50000) return tryOne(); fs.writeFileSync(_KR_FONT_PATH, b); _krFontReady = true; cb(null, _KR_FONT_PATH); } catch(e){ cb(e); } });
            }).on('error', () => tryOne());
        };
        get(url, 0);
    };
    tryOne();
}
// 업로드 인증서 URL → 서버 로컬 파일 경로(없으면 null). 레거시 data:URL은 호출부에서 처리.
function _docLocalPath(url){
    if (!url) return null;
    try { const base = path.basename(String(url).split('?')[0]); if(!/^(regdoc_|att_)/.test(base)) return null; for (const d of [PRIVATE_DOC_DIR, CHAT_UPLOAD_DIR]) { const p = path.join(d, base); if (fs.existsSync(p)) return p; } return null; } catch(_){ return null; }
}
// 📄 회원 1명의 심사 PDF(Buffer) 생성 — 회원정보 표 + 사업자등록증 + 자격증 이미지
function _buildMemberPdf(u, cb){
    if (!PDFDocument) return cb(new Error('서버에 pdfkit 미설치 — npm install pdfkit 후 재시작'));
    _ensureKrFont((fe, fontPath) => {
        try {
            const doc = new PDFDocument({ size:'A4', margin:40, info:{ Title:'KICC 가맹점 심사표 - '+(u.name||'') } });
            const chunks = []; doc.on('data', d => chunks.push(d)); doc.on('end', () => cb(null, Buffer.concat(chunks)));
            if (fontPath && !fe) { try { doc.registerFont('kr', fontPath); doc.font('kr'); } catch(_){} }
            const typeLabel = { dental_lab:'치과 기공소', dental_clinic:'치과 병·의원', medical:'일반 병·의원', pharmacy:'약국', medical_wholesale:'의약 도·소매', individual:'개인', general:'일반 상점/소매' };
            doc.fontSize(18).text('가맹점(사업자) 회원 심사 정보', { align:'center' });
            doc.moveDown(0.3);
            doc.fontSize(10).fillColor('#555').text('오름앤파트너스 · 신한카드 결제대행(KICC) 가맹점 심사용', { align:'center' });
            doc.fillColor('#000').moveDown(1);
            const rows = [
                ['접속 ID', u.name], ['대표자/실명', u.realname], ['업체 유형', typeLabel[u.business_type]||u.business_type||''],
                ['면허(자격) 번호', u.license_no||'-'],
                ['사업자등록번호', u.biz_no||'-'], ['상호', u.biz_company||'-'], ['대표자명', u.biz_ceo||'-'],
                ['사업장 주소', u.biz_addr||u.shipping_address||'-'], ['업태', u.biz_industry||'-'], ['종목', u.biz_item||'-'],
                ['연락처', u.phone||'-'], ['이메일', u.email||'-'],
                ['정산 은행', u.bank||'-'], ['정산 계좌', u.account||'-'],
                ['가입일시', u.created_at ? new Date(u.created_at).toLocaleString('ko-KR') : '-'],
                ['현재 MID', u.mid || '(미발급 — 심사 대기)'],
            ];
            const lx = 50, vx = 185, lw = 125; let y = doc.y;
            doc.fontSize(11);
            rows.forEach(kv => {
                const k = kv[0], v = (kv[1]==null||kv[1]==='') ? '-' : String(kv[1]);
                const vh = doc.heightOfString(v, { width: 320 });
                const rh = Math.max(22, vh + 8);
                doc.rect(lx, y, 500, rh).fillColor('#f3f4f6').fillAndStroke('#f3f4f6', '#dddddd');
                doc.rect(vx-10, y, 500-(vx-10-lx), rh).fillColor('#ffffff').fillAndStroke('#ffffff', '#dddddd');
                doc.fillColor('#111').text(k, lx+8, y+6, { width: lw-12 });
                doc.fillColor('#111').text(v, vx, y+6, { width: 315 });
                y += rh;
            });
            doc.y = y + 12;
            const _imgPage = (title, url) => {
                const lp = _docLocalPath(url);
                let buf = null, isPdf = false;
                if (lp) { if (/\.pdf$/i.test(lp)) isPdf = true; else { try { buf = fs.readFileSync(lp); } catch(_){} } }
                else if (/^data:image\//.test(String(url||''))) { try { buf = Buffer.from(String(url).replace(/^data:[^,]*,/,''), 'base64'); } catch(_){} }
                if (!buf && !isPdf) return;
                doc.addPage();
                doc.fontSize(14).fillColor('#000').text(title, { align:'center' }); doc.moveDown(0.5);
                if (isPdf) { doc.fontSize(11).fillColor('#b45309').text('※ 원본이 PDF로 업로드되어 본 심사표에는 이미지로 포함되지 않았습니다. 업로드 원본을 별도 확인하세요.', { align:'center' }); doc.fillColor('#000'); return; }
                try { doc.image(buf, 50, doc.y+10, { fit:[500,680], align:'center' }); } catch(e){ doc.fontSize(11).fillColor('#b91c1c').text('이미지 표시 실패: '+(e&&e.message), { align:'center' }); doc.fillColor('#000'); }
            };
            _imgPage('사업자등록증', u.biz_doc);
            _imgPage('자격증(면허증)', u.license_doc);
            doc.end();
        } catch(e){ cb(e); }
    });
}
// 💳 Admin: MID 입력 → 가입완료(결제 가능). mid 빈 값이면 해제.
app.post('/api/admin/set-mid', (req, res) => {
    if(!requireAdmin(req,res)) return;
    const name = String(req.body.name||'').trim();
    const mid = String(req.body.mid||'').trim();
    if(!name) return res.status(400).json({ error:'회원명 누락' });
    if(mid && !/^[A-Za-z0-9_\-]{3,40}$/.test(mid)) return res.status(400).json({ error:'MID 형식 오류(영문·숫자·_-, 3~40자).' });
    db.run(`UPDATE users SET mid=?, mid_issued_at=?, approval_status='approved' WHERE name=?`, [mid||null, mid?new Date().toISOString():null, name], function(err){
        if(!err && mid && mid !== 'LEGACY') _dropRrn(name);   // 가맹 가입이 끝나면 주민등록번호를 지운다
        if(err) return res.status(500).json({ error: err.message });
        if(this.changes===0) return res.status(404).json({ error:'회원을 찾을 수 없음' });
        res.json({ success:true, name, mid: mid||'' });
    });
});
// 📄 Admin: 회원 심사 PDF 다운로드(헤더 인증 — 클라이언트 fetch→blob)
app.get('/api/admin/member-pdf/:name', (req, res) => {
    if(!requireAdmin(req,res)) return;
    const name = String(req.params.name||'').trim();
    db.get(`SELECT * FROM users WHERE name=?`, [name], (e, u) => {
        if(e) return res.status(500).json({ error:e.message });
        if(!u) return res.status(404).json({ error:'회원을 찾을 수 없음' });
        _buildMemberPdf(u, (pe, buf) => {
            if(pe || !buf) return res.status(500).json({ error:(pe&&pe.message)||'PDF 생성 실패' });
            res.setHeader('Content-Type','application/pdf');
            res.setHeader('Content-Disposition','attachment; filename="member_'+encodeURIComponent(name)+'.pdf"');
            res.send(buf);
        });
    });
});
// ============================================================================================
// 💳 [카드결제 신청] KICC 접수에 필요한 신청 정보 — users 와 따로 보관해 로그인·회원 조회 응답에 섞이지 않게 한다.
//   대표자 주민등록번호는 제출할 때만 받아 암호화해 두고(열쇠는 DB 밖), 화면에는 앞 6자리만 보인다. MID 발급·반려·탈퇴 때 지운다. 서류는 PRIVATE_DOC_DIR 에 두고 본인·관리자만 연다.
// ============================================================================================
const MERCHANT_CONSENT_VER = '2026-12-28.3';
const MERCHANT_FIELDS = ['kind','corp_no','capital','company','biz_no','open_date','branch_date','industry','item','ceo','ceo_birth','ceo_phone','agent_name','agent_phone','biz_phone','fax','email','zip','addr','addr_detail','url'];
const MERCHANT_EDITABLE = ['draft','submitted','returned'];   // KICC 접수 뒤에는 가맹점이 고칠 수 없다
function _bizNoOk(v){
    const d = _digits(v); if (d.length !== 10 || /^(\d)\1{9}$/.test(d)) return false;
    const w = [1,3,7,1,3,7,1,3,5]; let s = 0; for (let i = 0; i < 9; i++) s += Number(d[i]) * w[i];
    s += Math.floor(Number(d[8]) * 5 / 10); return (10 - s % 10) % 10 === Number(d[9]);
}
function _ymdOk(v){
    if (!/^\d{8}$/.test(v)) return false; const y = +v.slice(0,4), m = +v.slice(4,6), d = +v.slice(6,8);
    const t = new Date(Date.UTC(y, m-1, d)); return y >= 1900 && y <= 2100 && t.getUTCFullYear() === y && t.getUTCMonth() === m-1 && t.getUTCDate() === d;
}
// KICC 양식: 주소는 앞 두 글자 시·도 표기로 통일하고 도로명까지와 건물번호를 나눈다
function _kiccAddr(v){
    const map = { '서울특별시':'서울','서울시':'서울','부산광역시':'부산','부산시':'부산','대구광역시':'대구','대구시':'대구','인천광역시':'인천','인천시':'인천','광주광역시':'광주','대전광역시':'대전','대전시':'대전','울산광역시':'울산','울산시':'울산','세종특별자치시':'세종','세종시':'세종','경기도':'경기','강원특별자치도':'강원','강원도':'강원','충청북도':'충북','충청남도':'충남','전북특별자치도':'전북','전라북도':'전북','전라남도':'전남','경상북도':'경북','경상남도':'경남','제주특별자치도':'제주','제주도':'제주' };
    const p = String(v || '').trim().replace(/\s+/g, ' ').split(' '); if (map[p[0]]) p[0] = map[p[0]];
    const s = p.join(' '), known = Object.values(map).includes(p[0]);
    const m = s.match(/^(.*\S(?:대로|로|길)) ((?:지하 ?)?\d+(?:-\d+)?(?: .*)?)$/) || s.match(/^(.*\S(?:동|리|가)) ((?:산 ?)?\d+(?:-\d+)?(?: .*)?)$/);
    return { full: s, known, road: m ? m[1] : '', no: m ? m[2] : '' };
}
function _merchantClean(b){
    const o = {}; MERCHANT_FIELDS.forEach(k => { o[k] = String((b && b[k]) == null ? '' : b[k]).replace(/[\u0000-\u001f<>]/g, ' ').trim().slice(0, k === 'addr' || k === 'addr_detail' || k === 'url' ? 200 : 80); });
    ['corp_no','capital','biz_no','open_date','branch_date','ceo_birth','ceo_phone','agent_phone','biz_phone','fax','zip'].forEach(k => { o[k] = _digits(o[k]); });
    if (o.ceo_birth.length > 6) o.ceo_birth = '';   // 생년월일 칸에는 6자리만
    if (o.kind !== 'corp' && o.kind !== 'personal') o.kind = '';
    if (o.kind !== 'corp') { o.corp_no = ''; o.capital = ''; }
    return o;
}
function _rrnOk(v){
    if (!/^\d{6}[1-8]\d{6}$/.test(v)) return false; const y = '1256'.includes(v[6]) ? '19' : '20'; return _ymdOk(y + v.slice(0, 6)) && y + v.slice(0, 6) <= _yyyymmdd();
}
// 주민등록번호는 암호화된 연결(https)로만 받고 돌려준다
function _rrnConnOk(req){ const p = String(req.headers['x-forwarded-proto'] || '').split(',')[0].trim(); if (p) return p === 'https'; return /^(::1|127\.|::ffff:127\.)/.test((req.socket && req.socket.remoteAddress) || ''); }
function _dropRrn(name){ db.run(`UPDATE merchant_apps SET rrn_enc=NULL WHERE user=?`, [name]); }
function _merchantCheck(o, docs, hasRrn){
    const e = {}, need = (k, m) => { if (!o[k]) e[k] = m; };
    need('kind', '개인사업자인지 법인인지 골라 주세요.'); need('company', '상호를 입력해 주세요.'); need('ceo', '대표자명을 입력해 주세요.');
    need('industry', '업종을 입력해 주세요.'); need('item', '실제로 판매하는 상품을 입력해 주세요.');
    if (!_bizNoOk(o.biz_no)) e.biz_no = '사업자등록번호 10자리를 다시 확인해 주세요.';
    const today = _yyyymmdd();
    if (!_ymdOk(o.open_date) || o.open_date > today) e.open_date = '개업일을 8자리로 입력해 주세요. 예: 20150302';
    if (o.branch_date && !_ymdOk(o.branch_date)) e.branch_date = '날짜를 8자리로 입력해 주세요.';
    if (!hasRrn) e.ceo_rrn = '대표자 주민등록번호 13자리를 입력해 주세요.';
    if (o.kind === 'corp') { if (o.corp_no.length !== 13) e.corp_no = '법인등록번호 13자리를 입력해 주세요.'; if (!Number(o.capital)) e.capital = '자본금을 입력해 주세요.'; }
    if (!/^01\d{8,9}$/.test(o.ceo_phone)) e.ceo_phone = '전자계약 문자를 받을 휴대폰 번호를 입력해 주세요.';
    if (o.agent_phone && !/^01\d{8,9}$/.test(o.agent_phone)) e.agent_phone = '대리인 휴대폰 번호를 확인해 주세요.';
    if (!!o.agent_phone !== !!o.agent_name) e[o.agent_name ? 'agent_phone' : 'agent_name'] = '대리인은 이름과 휴대폰을 함께 입력해 주세요.';
    if (!/^(0|1)\d{7,11}$/.test(o.biz_phone)) e.biz_phone = '사업장 전화번호를 입력해 주세요.';
    if (o.fax && !/^\d{8,12}$/.test(o.fax)) e.fax = '팩스 번호를 확인해 주세요.';
    if (!/^[^\s@,;]+@[^\s@,;]+\.[^\s@,;]+$/.test(o.email)) e.email = '이메일을 확인해 주세요.';
    if (!/^\d{5}$/.test(o.zip)) e.zip = '[주소 찾기]로 우편번호를 채워 주세요.';
    const a = _kiccAddr(o.addr); if (!a.known || !a.no) e.addr = '[주소 찾기]로 시·도부터 건물번호까지 채워 주세요.';
    if (o.url && !/^https?:\/\/[^\s]+\.[^\s]+$/i.test(o.url)) e.url = '홈페이지 주소는 https:// 로 시작해야 합니다.';
    if (!docs || !docs.biz) e.doc_biz = '사업자등록증을 올려 주세요.';
    return e;
}
// 서류는 실제 파일 머리글을 보고 종류를 정한다(확장자만 믿지 않음)
function _docExt(buf){
    const h = buf.subarray(0, 12), a = h.toString('latin1');
    if (h[0] === 0xff && h[1] === 0xd8) return '.jpg'; if (a.startsWith('\x89PNG')) return '.png'; if (a.startsWith('%PDF')) return '.pdf';
    if (a.startsWith('RIFF') && a.slice(8) === 'WEBP') return '.webp'; if (a.startsWith('GIF8')) return '.gif'; if (a.startsWith('BM')) return '.bmp';
    if (a.slice(4, 8) === 'ftyp' && /hei|mif|hev/.test(a.slice(8))) return '.heic'; return '';
}
function _saveRegDocFile(b64, kind){
    const buf = Buffer.from(String(b64 || '').replace(/^data:[^,]*,/, ''), 'base64');
    if (!buf.length) throw new Error('파일이 비어 있습니다.'); if (buf.length > 20 * 1024 * 1024) throw new Error('20MB 이하 파일만 올릴 수 있습니다.');
    const ext = _docExt(buf); if (!ext) throw new Error('사진(JPG·PNG)이나 PDF만 올릴 수 있습니다.');
    const name = 'regdoc_' + kind + '_' + Date.now() + '_' + crypto.randomBytes(12).toString('hex') + ext;
    fs.writeFileSync(path.join(PRIVATE_DOC_DIR, name), buf, { mode: 0o600 }); return name;
}
function _dropRegDoc(ref){ const p = _docLocalPath(ref); if (p && path.dirname(p) === PRIVATE_DOC_DIR) { try { fs.unlinkSync(p); } catch (_) {} } }
const _parseJson = (s, d) => { try { return JSON.parse(s) || d; } catch (_) { return d; } };
function _merchantRow(name, cb){
    db.get(`SELECT * FROM users WHERE name=?`, [name], (e, u) => { if (e || !u) return cb(e || new Error('회원을 찾을 수 없음'));
        db.get(`SELECT * FROM merchant_apps WHERE user=?`, [name], (e2, a) => cb(e2, u, a || null)); });
}
function _merchantView(u, a){
    const saved = a ? _parseJson(a.data, {}) : {};
    const base = { company:u.biz_company, biz_no:u.biz_no, ceo:u.biz_ceo, industry:u.biz_industry, item:u.biz_item, ceo_phone:_digits(u.phone), email:u.email };
    const data = {}; MERCHANT_FIELDS.forEach(k => { data[k] = saved[k] !== undefined ? saved[k] : (base[k] || ''); });
    const docs = { biz: !!_docLocalPath(u.biz_doc), lic: !!_docLocalPath(u.license_doc) }, status = a ? a.status : 'none', hasMid = !!u.mid && u.mid !== 'LEGACY';
    return { user:u.name, business_type:u.business_type, eligible: !!u.business_type && u.business_type !== 'individual', required: KICC_REG_TYPES.includes(u.business_type) && !u.mid,
        has_mid:hasMid, status, editable: !hasMid && (status === 'none' || MERCHANT_EDITABLE.includes(status)), data, docs, note: a ? (a.note || '') : '',
        submitted_at: a ? a.submitted_at : null, consent_at: a ? a.consent_at : null, consent_ver: MERCHANT_CONSENT_VER, rrn_set: !!(a && a.rrn_enc), errors:_merchantCheck(data, docs, !!(a && a.rrn_enc)), addr:_kiccAddr(data.addr), progress:_kiccProgress(u, a, data) };
}
app.get('/api/merchant/app', (req, res) => {
    const me = requireUser(req, res); if (!me) return; const who = String(req.query.user || me);
    if (who !== me && !isAdminName(me)) return res.status(403).json({ error: '본인 신청만 볼 수 있습니다.' });
    res.set('Cache-Control', 'no-store'); _merchantRow(who, (e, u, a) => e ? res.status(404).json({ error: e.message }) : _ownAcct(who).catch(() => ({})).then(w => res.json({ ..._merchantView(u, a), pay_wait:!!w.error })));
});
app.post('/api/merchant/app', (req, res) => {
    const me = requireUser(req, res); if (!me) return; const submit = !!(req.body && req.body.submit);
    _merchantRow(me, (e, u, a) => {
        if (e) return res.status(500).json({ error: e.message });
        const v = _merchantView(u, a);
        if (!v.eligible) return res.status(400).json({ error: '사업자 회원만 신청할 수 있습니다.' });
        if (!v.editable) return res.status(409).json({ error: 'KICC에 접수된 뒤에는 고칠 수 없습니다. 관리자에게 문의해 주세요.' });
        const o = _merchantClean(req.body && req.body.data), rrn = _digits(req.body && req.body.data && req.body.data.ceo_rrn);
        o.ceo_birth = v.data.ceo_birth || '';
        if (submit && rrn && !_rrnConnOk(req)) return res.status(400).json({ error: '안전한 주소(https)로 접속해 제출해 주세요.' });
        const errors = _merchantCheck(o, v.docs, v.rrn_set || !!rrn); if (rrn && !_rrnOk(rrn)) errors.ceo_rrn = '주민등록번호 13자리를 다시 확인해 주세요.';
        const consent = !!(req.body && req.body.consent);
        if (submit && !consent) errors.consent = 'KICC와 카드사에 신청 정보를 제공하는 데 동의해 주세요.';
        if (submit && !(req.body && req.body.consent_rrn)) errors.consent_rrn = '주민등록번호를 가맹 가입에 쓰는 데 동의해 주세요.';
        let enc = null;   // 임시 저장에서는 주민등록번호를 남기지 않는다
        if (submit && rrn && !Object.keys(errors).length) { try { enc = _sealText(rrn, 'rrn:' + me); o.ceo_birth = rrn.slice(0, 6); } catch (x) { console.error('주민등록번호 암호화 실패:', x.message); return res.status(500).json({ error: '안전하게 저장하지 못해 제출을 멈췄습니다. 관리자에게 문의해 주세요.' }); } }
        const ok = submit && !Object.keys(errors).length, now = new Date().toISOString();
        // 접수한 신청을 고치다 말면 다시 '작성 중'이 되어, 확인이 끝나지 않은 내용이 KICC로 나가지 않는다
        const status = ok ? 'submitted' : (a && a.status === 'returned' ? 'returned' : 'draft');
        const hist = a ? _parseJson(a.history, []) : []; if (!a || a.status !== status || ok) hist.push({ at: now, by: me, status });
        db.run(`INSERT INTO merchant_apps (user,status,data,note,consent_at,consent_ver,submitted_at,updated_at,history,rrn_enc) VALUES (?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(user) DO UPDATE SET status=excluded.status, data=excluded.data, note=excluded.note, consent_at=excluded.consent_at, consent_ver=excluded.consent_ver, submitted_at=excluded.submitted_at, updated_at=excluded.updated_at, history=excluded.history, rrn_enc=IFNULL(excluded.rrn_enc, merchant_apps.rrn_enc)`,
            [me, status, JSON.stringify(o), ok ? '' : (a && a.note) || '', ok ? now : (a && a.consent_at) || null, ok ? MERCHANT_CONSENT_VER : (a && a.consent_ver) || null, ok ? now : (a && a.submitted_at) || null, now, JSON.stringify(hist.slice(-50)), enc], (e2) => {
            if (e2) return res.status(500).json({ error: e2.message });
            if (!ok) return res.status(submit ? 422 : 200).json({ success: !submit, status, errors, error: submit ? '빠졌거나 잘못된 항목이 있습니다.' : undefined });
            // 세금계산서용 사업자 정보는 비어 있던 칸만 채운다
            const fill = (c) => `${c}=CASE WHEN IFNULL(${c},'')='' THEN ? ELSE ${c} END`;
            db.run(`UPDATE users SET review_mailed=0, ${['biz_no','biz_company','biz_ceo','biz_addr','biz_industry','biz_item'].map(fill).join(', ')} WHERE name=?`,
                [o.biz_no, o.company, o.ceo, [o.addr, o.addr_detail].filter(Boolean).join(' '), o.industry, o.item, me], (e3) => e3 ? res.status(500).json({ error: e3.message }) : res.json({ success: true, status, errors: {} }));
        });
    });
});
app.post('/api/merchant/doc', (req, res) => {
    const me = requireUser(req, res); if (!me) return; const kind = String((req.body && req.body.kind) || ''), col = { biz:'biz_doc', lic:'license_doc' }[kind];
    if (!col) return res.status(400).json({ error: '서류 종류가 올바르지 않습니다.' });
    _merchantRow(me, (e, u, a) => {
        if (e) return res.status(500).json({ error: e.message }); const v = _merchantView(u, a);
        if (!v.eligible) return res.status(400).json({ error: '사업자 회원만 신청할 수 있습니다.' });
        if (!v.editable) return res.status(409).json({ error: 'KICC에 접수된 뒤에는 고칠 수 없습니다. 관리자에게 문의해 주세요.' });
        let name; try { name = _saveRegDocFile(req.body.b64, kind); } catch (x) { return res.status(400).json({ error: x.message }); }
        db.run(`UPDATE users SET ${col}=?, review_mailed=0 WHERE name=?`, [name, me], (e2) => {
            if (e2) { _dropRegDoc(name); return res.status(500).json({ error: e2.message }); }
            _dropRegDoc(u[col]); res.json({ success: true });
        });
    });
});
app.get('/api/merchant/doc/:user/:kind', (req, res) => {
    const who = String(req.params.user), me = requireSelfOrAdmin(req, res, who); if (!me) return; const col = { biz:'biz_doc', lic:'license_doc' }[req.params.kind];
    if (!col) return res.status(404).json({ error: '서류가 없습니다.' });
    db.get(`SELECT ${col} ref FROM users WHERE name=?`, [who], (e, r) => {
        const p = r && _docLocalPath(r.ref); if (e || !p) return res.status(404).json({ error: '서류가 없습니다.' });
        if (me !== who) console.log('📄 서류 열람', me, '→', who, req.params.kind);
        res.set({ 'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff', 'Content-Disposition': 'inline' }); res.type(path.extname(p)); res.send(fs.readFileSync(p));
    });
});
// 관리자: KICC 접수에 쓸 주민등록번호 확인 — 볼 때마다 누가 언제 봤는지 남긴다
app.post('/api/admin/merchant-rrn', (req, res) => {
    const me = requireAdmin(req, res); if (!me) return; const name = String((req.body && req.body.name) || ''); res.set('Cache-Control', 'no-store');
    if (!_rrnConnOk(req)) return res.status(400).json({ error: '안전한 주소(https)로 접속해 주세요.' });
    db.get(`SELECT rrn_enc, history FROM merchant_apps WHERE user=?`, [name], (e, a) => {
        if (e || !a || !a.rrn_enc) return res.status(404).json({ error: '저장된 주민등록번호가 없습니다.' });
        let v; try { v = _openText(a.rrn_enc, 'rrn:' + name); } catch (_) { return res.status(500).json({ error: '주민등록번호를 풀지 못했습니다. 서버의 열쇠 파일을 확인해 주세요.' }); }
        const h = _parseJson(a.history, []); h.push({ at: new Date().toISOString(), by: me, status: 'rrn_view' });
        db.run(`UPDATE merchant_apps SET history=? WHERE user=?`, [JSON.stringify(h.slice(-50)), name], (e2) => { if (e2) return res.status(500).json({ error: '열람 기록을 남기지 못해 보여 드리지 않습니다.' }); console.log('🔐 주민등록번호 열람', me, '→', name); res.json({ rrn: v.slice(0, 6) + '-' + v.slice(6) }); });
    });
});
// 관리자: 보완 요청 — 가맹점이 이유를 보고 다시 제출한다
app.post('/api/admin/merchant-return', (req, res) => {
    const me = requireAdmin(req, res); if (!me) return; const name = String((req.body && req.body.name) || ''), note = String((req.body && req.body.note) || '').trim().slice(0, 500);
    if (!note) return res.status(400).json({ error: '무엇을 고쳐야 하는지 적어 주세요.' });
    db.get(`SELECT status, history FROM merchant_apps WHERE user=?`, [name], (e, a) => {
        if (e || !a) return res.status(404).json({ error: '신청이 없습니다.' }); if (a.status !== 'submitted') return res.status(409).json({ error: '제출된 신청만 돌려보낼 수 있습니다.' });
        const now = new Date().toISOString(), h = _parseJson(a.history, []); h.push({ at: now, by: me, status: 'returned', note });
        db.run(`UPDATE merchant_apps SET status='returned', note=?, updated_at=?, history=? WHERE user=?`, [note, now, JSON.stringify(h.slice(-50)), name], (e2) => {
            if (e2) return res.status(500).json({ error: e2.message });
            try { sendPushToUser(name, { title: '카드결제 신청 보완 요청', body: note, tag: 'merchant-app' }); } catch (_) {}
            res.json({ success: true });
        });
    });
});

// ============================================================================================
// 📮 [KICC 접수] 취합본·카드사 심사요청서(엑셀)·결제경로(PPT)를 만들어 KICC에 메일로 접수한다.
//   관리자가 [KICC에 접수]를 눌러야만 나간다(자동 발송 없음). 양식에는 생년월일 6자리만 들어가고 주민등록번호 13자리는 넣지 않는다.
// ============================================================================================
const KICC_TO_DEFAULT = 'ebiz_cs@kicc.co.kr; syhwang@kicc.co.kr', KICC_SENDER = '오름앤파트너스', KICC_SITE = 'https://earth.rayaox.com';
const KICC_MAIL_MAX = 16 * 1024 * 1024;   // 첨부 합계(메일로 바꾸면 1.37배) — 넘으면 가맹점 단위로 나눠 보낸다
const KICC_SHOT_DIR = path.join(PRIVATE_DOC_DIR, 'kicc_shots');
const KICC_SLOTS = [['login','로그인','아이디 : {ID} / 비밀번호 : {PW}',1],['product','상품 화면','주문할 상품을 선택합니다.',1],['order','주문서와 결제수단','내용을 입력하고 “신용카드”를 선택합니다.',1],['cart','장바구니','장바구니에서 상품을 고르고 “주문하기”를 누릅니다.',0],['pay','결제하기','주문 내용을 확인하고 “결제하기”를 누릅니다.',1],['pg1','결제창 1','카드사를 선택합니다.',1],['pg2','결제창 2','카드 정보를 입력하고 결제를 마칩니다.',1]];

// ---- ZIP(엑셀·PPT·묶음 내려받기 공용)
const _crcTab = (() => { const t = new Uint32Array(256); for (let i = 0; i < 256; i++) { let c = i; for (let k = 0; k < 8; k++) c = c & 1 ? 0xEDB88320 ^ (c >>> 1) : c >>> 1; t[i] = c >>> 0; } return t; })();
function _crc32(b){ let c = 0xFFFFFFFF; for (let i = 0; i < b.length; i++) c = _crcTab[(c ^ b[i]) & 255] ^ (c >>> 8); return (c ^ 0xFFFFFFFF) >>> 0; }
function _zipFiles(files){
    const out = [], dir = []; let off = 0; const n = new Date(Date.now() + 9 * 3600e3), dt = ((n.getUTCFullYear() - 1980) << 9 | (n.getUTCMonth() + 1) << 5 | n.getUTCDate()) & 0xffff, tm = n.getUTCHours() << 11 | n.getUTCMinutes() << 5 | n.getUTCSeconds() >> 1;
    for (const f of files) {
        const name = Buffer.from(f.name, 'utf8'), raw = Buffer.isBuffer(f.buf) ? f.buf : Buffer.from(f.buf, 'utf8'), stored = /\.(jpe?g|png|zip|xlsx|pptx)$/i.test(f.name), z = stored ? raw : zlib.deflateRawSync(raw), crc = _crc32(raw);
        const h = Buffer.alloc(30); h.writeUInt32LE(0x04034b50, 0); h.writeUInt16LE(20, 4); h.writeUInt16LE(0x800, 6); h.writeUInt16LE(stored ? 0 : 8, 8); h.writeUInt16LE(tm, 10); h.writeUInt16LE(dt, 12); h.writeUInt32LE(crc, 14); h.writeUInt32LE(z.length, 18); h.writeUInt32LE(raw.length, 22); h.writeUInt16LE(name.length, 26);
        const c = Buffer.alloc(46); c.writeUInt32LE(0x02014b50, 0); c.writeUInt16LE(20, 4); h.copy(c, 6, 4, 30); c.writeUInt32LE(off, 42); dir.push(c, name); out.push(h, name, z); off += 30 + name.length + z.length;
    }
    const d = Buffer.concat(dir), e = Buffer.alloc(22); e.writeUInt32LE(0x06054b50, 0); e.writeUInt16LE(files.length, 8); e.writeUInt16LE(files.length, 10); e.writeUInt32LE(d.length, 12); e.writeUInt32LE(off, 16);
    return Buffer.concat([...out, d, e]);
}
const _x = (s) => String(s == null ? '' : s).replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\ufffe\uffff]/g, '').replace(/[&<>"]/g, c => ({ '&':'&amp;', '<':'&lt;', '>':'&gt;', '"':'&quot;' }[c]));
const _XML = '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n', _RNS = 'http://schemas.openxmlformats.org/officeDocument/2006/relationships', _PKG = 'http://schemas.openxmlformats.org/package/2006/';
const _rels = (a) => _XML + `<Relationships xmlns="${_PKG}relationships">` + a.map(([id, t, to]) => `<Relationship Id="${id}" Type="${_RNS}/${t}" Target="${to}"/>`).join('') + '</Relationships>';
const _ctypes = (a) => _XML + `<Types xmlns="${_PKG}content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Default Extension="jpg" ContentType="image/jpeg"/><Default Extension="png" ContentType="image/png"/>` + a.map(([p, t]) => `<Override PartName="${p}" ContentType="application/vnd.openxmlformats-officedocument.${t}+xml"/>`).join('') + '</Types>';
// JPG·PNG만 문서에 넣을 수 있다
function _imgInfo(b){
    if (!b || b.length < 24) return null; if (b.readUInt32BE(0) === 0x89504e47) return { ext:'png', w:b.readUInt32BE(16), h:b.readUInt32BE(20) };
    if (b[0] !== 0xff || b[1] !== 0xd8) return null; let i = 2;
    while (i + 9 < b.length) { if (b[i] !== 0xff) { i++; continue; } const m = b[i+1]; if (m === 0xff) { i++; continue; } if (m >= 0xc0 && m <= 0xcf && ![0xc4,0xc8,0xcc].includes(m)) return { ext:'jpg', h:b.readUInt16BE(i+5), w:b.readUInt16BE(i+7) }; if (m === 1 || (m >= 0xd0 && m <= 0xd8)) { i += 2; continue; } i += 2 + b.readUInt16BE(i+2); }
    return null;
}
// ---- 엑셀. 칸 = [값, 모양]. 모양: 0 기본 1 KICC 제목 2 제휴사 제목 3 본문 4 필수 제목 5 일반 제목 6 설명 7 위 구분줄 8 숫자
const _colName = (i) => { let s = ''; for (i++; i; i = Math.floor((i - 1) / 26)) s = String.fromCharCode(65 + (i - 1) % 26) + s; return s; };
function _xlsx(sheets){
    const f = [], ov = [['/xl/workbook.xml', 'spreadsheetml.sheet.main'], ['/xl/styles.xml', 'spreadsheetml.styles']];
    const font = (sz, extra) => `<font>${extra || ''}<sz val="${sz}"/><name val="맑은 고딕"/></font>`, fill = (c) => `<fill><patternFill patternType="solid"><fgColor rgb="${c}"/><bgColor indexed="64"/></patternFill></fill>`, side = ['left','right','top','bottom'].map(k => `<${k} style="thin"><color auto="1"/></${k}>`).join('');
    const xf = (fo, fi, bo, nf, al) => `<xf numFmtId="${nf}" fontId="${fo}" fillId="${fi}" borderId="${bo}" xfId="0" applyFont="1" applyFill="1" applyBorder="1" applyNumberFormat="1" applyAlignment="1"><alignment vertical="center" ${al}/></xf>`, C = 'horizontal="center"', CW = C + ' wrapText="1"';
    const styles = _XML + `<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><fonts count="4">${font(11)}${font(10, '<b/>')}${font(10, '<b/><color rgb="FFFFFFFF"/>').replace(/(<color[^>]*>)(<sz[^>]*>)/, '$2$1')}${font(10)}</fonts><fills count="6"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill>${fill('FFFFC000')}${fill('FFC00000')}${fill('FFFFFF00')}${fill('FFD9D9D9')}</fills><borders count="2"><border><left/><right/><top/><bottom/><diagonal/></border><border>${side}<diagonal/></border></borders><cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs><cellXfs count="9">`
        + xf(0,0,0,0,'') + xf(1,2,1,0,CW) + xf(2,3,1,0,CW) + xf(3,0,1,49,C) + xf(1,4,1,0,CW) + xf(1,5,1,0,CW) + xf(3,0,0,0,'wrapText="1"') + xf(1,0,0,0,C) + xf(3,0,1,1,C) + '</cellXfs></styleSheet>';
    sheets.forEach((s, si) => {
        const n = si + 1; ov.push([`/xl/worksheets/sheet${n}.xml`, 'spreadsheetml.worksheet']);
        const rows = s.rows.map((r, ri) => r && r.length ? `<row r="${ri+1}"${s.heights && s.heights[ri] ? ` ht="${s.heights[ri]}" customHeight="1"` : ''}>` + r.map((c, ci) => { if (!c) return ''; const at = `r="${_colName(ci)}${ri+1}" s="${c[1] || 0}"`; return c[0] === '' || c[0] == null ? `<c ${at}/>` : typeof c[0] === 'number' ? `<c ${at}><v>${c[0]}</v></c>` : `<c ${at} t="inlineStr"><is><t xml:space="preserve">${_x(c[0])}</t></is></c>`; }).join('') + '</row>' : '').join('');
        f.push({ name:`xl/worksheets/sheet${n}.xml`, buf:_XML + `<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="${_RNS}"><sheetViews><sheetView workbookViewId="0"${si ? '' : ' tabSelected="1"'}>${s.freeze ? `<pane xSplit="${s.freeze[0]}" ySplit="${s.freeze[1]}" topLeftCell="${_colName(s.freeze[0])}${s.freeze[1]+1}" activePane="bottomRight" state="frozen"/>` : ''}</sheetView></sheetViews><sheetFormatPr defaultRowHeight="16.5"/>${s.cols ? '<cols>' + s.cols.map((w, i) => `<col min="${i+1}" max="${i+1}" width="${w}" customWidth="1"/>`).join('') + '</cols>' : ''}<sheetData>${rows}</sheetData>${s.merges ? `<mergeCells count="${s.merges.length}">${s.merges.map(m => `<mergeCell ref="${m}"/>`).join('')}</mergeCells>` : ''}${s.image ? '<drawing r:id="rId1"/>' : ''}</worksheet>` });
        if (s.image) { const im = s.image, k = Math.min(753 / im.w, 1064 / im.h), cx = Math.round(im.w * k * 9525), cy = Math.round(im.h * k * 9525); ov.push([`/xl/drawings/drawing${n}.xml`, 'drawing']);
            f.push({ name:`xl/worksheets/_rels/sheet${n}.xml.rels`, buf:_rels([['rId1','drawing',`../drawings/drawing${n}.xml`]]) }, { name:`xl/drawings/_rels/drawing${n}.xml.rels`, buf:_rels([['rId1','image',`../media/image${n}.${im.ext}`]]) }, { name:`xl/media/image${n}.${im.ext}`, buf:im.buf },
                { name:`xl/drawings/drawing${n}.xml`, buf:_XML + `<xdr:wsDr xmlns:xdr="http://schemas.openxmlformats.org/drawingml/2006/spreadsheetDrawing" xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main"><xdr:oneCellAnchor><xdr:from><xdr:col>0</xdr:col><xdr:colOff>0</xdr:colOff><xdr:row>0</xdr:row><xdr:rowOff>0</xdr:rowOff></xdr:from><xdr:ext cx="${cx}" cy="${cy}"/><xdr:pic><xdr:nvPicPr><xdr:cNvPr id="2" name="사업자등록증"/><xdr:cNvPicPr><a:picLocks noChangeAspect="1"/></xdr:cNvPicPr></xdr:nvPicPr><xdr:blipFill><a:blip xmlns:r="${_RNS}" r:embed="rId1"/><a:stretch><a:fillRect/></a:stretch></xdr:blipFill><xdr:spPr><a:xfrm><a:off x="0" y="0"/><a:ext cx="${cx}" cy="${cy}"/></a:xfrm><a:prstGeom prst="rect"><a:avLst/></a:prstGeom></xdr:spPr></xdr:pic><xdr:clientData/></xdr:oneCellAnchor></xdr:wsDr>` }); }
    });
    return _zipFiles([{ name:'[Content_Types].xml', buf:_ctypes(ov) }, { name:'_rels/.rels', buf:_rels([['rId1','officeDocument','xl/workbook.xml']]) },
        { name:'xl/workbook.xml', buf:_XML + `<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="${_RNS}"><sheets>${sheets.map((s, i) => `<sheet name="${_x(s.name)}" sheetId="${i+1}" r:id="rId${i+1}"/>`).join('')}</sheets></workbook>` },
        { name:'xl/_rels/workbook.xml.rels', buf:_rels([...sheets.map((s, i) => [`rId${i+1}`, 'worksheet', `worksheets/sheet${i+1}.xml`]), [`rId${sheets.length+1}`, 'styles', 'styles.xml']]) }, { name:'xl/styles.xml', buf:styles }, ...f]);
}
const _telFmt = (v) => { const d = _digits(v); let m; if ((m = d.match(/^(02)(\d{3,4})(\d{4})$/)) || (m = d.match(/^(0\d{2})(\d{3,4})(\d{4})$/)) || (m = d.match(/^(050\d)(\d{3,4})(\d{4})$/))) return m.slice(1).join('-'); return (m = d.match(/^(1\d{3})(\d{4})$/)) ? m.slice(1).join('-') : d; };
const _bizFmt = (v) => { const d = _digits(v); return d.length === 10 ? d.slice(0,3) + '-' + d.slice(3,5) + '-' + d.slice(5) : d; };
const _storeUrl = (id) => KICC_SITE + '/store/' + encodeURIComponent(id);
// 취합본 — KICC가 채우는 B~K는 비워 둔다
function _kiccSummaryXlsx(list){
    const K = ['심사여부','전자계약\n여부','MID/TID\n발급여부','신청일자','SMS발송일자','SMS재발송\n(가맹점요청)','비고','영중소구분\n(22년 상)','영중소구분\n(22년 하)','영중소구분\n(23년 상)'], P = ['구분\n(개인/법인)','법인번호','자본금\n(법인필수)','사업자명\n(사업자등록증상 명칭)','사업자번호','개업년월일\n(8자리숫자)','지점오픈일\n(8자리숫자)','업종\n(사업자등록증상/교육관련기입)','대표자명','대표자\n생년월일','대표자핸드폰번호','대리인핸드폰번호','사업장전화번호','e-mail주소','우편번호','사업자등록증상 주소지 [앞]\n(필히 결제경로에도 동일한 주소지 등록)','사업자등록증상 주소지 [뒤]\n(필히 결제경로에도 동일한 주소지 등록)','비고','추진서'];
    const rows = [[null, ...K.map((_, i) => [i < 8 ? 'KICC기입' : '', 7]), ...P.map((_, i) => [i < 18 ? '제휴사기입' : '', 7])], [['NO', 1], ...K.map(v => [v, 1]), ...P.map(v => [v, 2])]];
    list.forEach((m, i) => { const d = m.data, corp = d.kind === 'corp', t = (v) => [v || '', 3];
        rows.push([[i + 1, 8], ...K.map(() => ['', 3]), t(corp ? '법인' : '개인'), t(corp ? d.corp_no.slice(0,6) + '-' + d.corp_no.slice(6) : ''), corp ? [Number(d.capital), 8] : ['', 3], t(d.company), [Number(d.biz_no), 8], t(d.open_date), t(d.branch_date || d.open_date), t(d.industry), t(d.ceo), t(d.ceo_birth), t(d.ceo_phone), t(d.agent_phone), t(d.biz_phone), t(d.email), t(d.zip), t(m.addr.full), t(d.addr_detail), t(d.agent_name ? '대리인: ' + d.agent_name : ''), t('')]); });
    return _xlsx([{ name:'취합본', cols:[7,11,10,13,16,15,12,30,11,11,11,11,16,14,35,18,17,17,31,13,15,20,18,20,30,11,42,46,20,9], heights:[18,40], freeze:[4,2], rows }]);
}
// 카드사 심사요청서 — 노란 칸이 필수
function _kiccReviewXlsx(m, cfg){
    const d = m.data, H = [['사업자번호',1],['ID'],['상호',1],['요청사항',1],['업종선택'],['업종',1],['대표자',1],['생년월일',1],['서비스종류'],['우편번호',1],['주소(도로명까지)',1],['주소(건물번호/번지)',1],['전화번호',1],['핸드폰'],['이메일'],['FAX번호',1],['도메인',1],['대표자우편번호'],['주소앞'],['주소뒤'],['테스트ID'],['테스트PW']];
    const t = (v) => [v || '', 3], tel = _telFmt(d.biz_phone);
    const row = [[Number(d.biz_no), 8], t(''), t(d.company), t('심사진행'), t(''), t(d.item), t(d.ceo), t(d.ceo_birth), t(''), t(d.zip), t(m.addr.road), t([m.addr.no, d.addr_detail].filter(Boolean).join(', ')), t(tel), t(_telFmt(d.ceo_phone)), t(d.email), t(_telFmt(d.fax) || tel), t(m.store ? _storeUrl(m.store.id) : ''), t(''), t(''), t(''), t(cfg.testId), t(cfg.testPw)];
    const biz = m.bizBuf && _imgInfo(m.bizBuf);
    return _xlsx([{ name:'신규심사요청양식', cols:[14,6,24,10,9,22,11,11,10,10,28,24,15,15,24,15,46,14,14,14,12,12], heights:[20,20], rows:[H.map(h => [h[0], h[1] ? 4 : 5]), row] },
        { name:'사업자등록증', rows: biz ? [] : [[['사업자등록증은 메일에 파일로 따로 첨부했습니다.', 6]]], cols: biz ? null : [60], image: biz ? { ...biz, buf:m.bizBuf } : null }]);
}
// ---- 결제경로 PPT(16:9)
const _PA = 'xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main" xmlns:r="' + _RNS + '" xmlns:p="http://schemas.openxmlformats.org/presentationml/2006/main"', _TREE = '<p:nvGrpSpPr><p:cNvPr id="1" name=""/><p:cNvGrpSpPr/><p:nvPr/></p:nvGrpSpPr><p:grpSpPr><a:xfrm><a:off x="0" y="0"/><a:ext cx="0" cy="0"/><a:chOff x="0" y="0"/><a:chExt cx="0" cy="0"/></a:xfrm></p:grpSpPr>';
function _pptx(slides){
    const U = 12700, W = 960, H = 540, f = [], ov = [['/ppt/presentation.xml','presentationml.presentation.main'],['/ppt/slideMasters/slideMaster1.xml','presentationml.slideMaster'],['/ppt/slideLayouts/slideLayout1.xml','presentationml.slideLayout'],['/ppt/theme/theme1.xml','theme']];
    const box = (id, x, y, w, h, txt, sz, o) => `<p:sp><p:nvSpPr><p:cNvPr id="${id}" name="글 ${id}"/><p:cNvSpPr txBox="1"/><p:nvPr/></p:nvSpPr><p:spPr><a:xfrm><a:off x="${x*U}" y="${y*U}"/><a:ext cx="${w*U}" cy="${h*U}"/></a:xfrm><a:prstGeom prst="rect"><a:avLst/></a:prstGeom><a:noFill/></p:spPr><p:txBody><a:bodyPr wrap="square" lIns="0" tIns="0" rIns="0" bIns="0" anchor="${o && o.mid ? 'ctr' : 't'}"/><a:lstStyle/>${String(txt).split('\n').map(l => `<a:p><a:pPr algn="${o && o.mid ? 'ctr' : 'l'}"/><a:r><a:rPr lang="ko-KR" sz="${sz*100}"${o && o.b ? ' b="1"' : ''}><a:solidFill><a:srgbClr val="${(o && o.c) || '222222'}"/></a:solidFill><a:latin typeface="맑은 고딕"/><a:ea typeface="맑은 고딕"/></a:rPr><a:t>${_x(l)}</a:t></a:r></a:p>`).join('')}</p:txBody></p:sp>`;
    slides.forEach((s, i) => {
        const n = i + 1; let body = ''; const rel = [['rId1','slideLayout','../slideLayouts/slideLayout1.xml']];
        if (s.cover) body = box(2, 80, 190, 800, 70, s.title, 36, { mid:1, b:1 }) + box(3, 80, 280, 800, 30, s.text, 18, { mid:1, c:'666666' });
        else { body = box(2, 40, 22, 880, 30, `${i}. ${s.title}`, 20, { b:1 }) + box(3, 40, 54, 880, 24, s.text, 14, { c:'444444' });
            if (s.img) { const k = Math.min(880 / s.img.w, 430 / s.img.h), w = s.img.w * k, h = s.img.h * k, x = (W - w) / 2, y = 90 + (430 - h) / 2; rel.push(['rId2','image',`../media/image${n}.${s.img.ext}`]); f.push({ name:`ppt/media/image${n}.${s.img.ext}`, buf:s.img.buf });
                body += `<p:pic><p:nvPicPr><p:cNvPr id="4" name="${_x(s.title)}" descr="${_x(s.title)}"/><p:cNvPicPr><a:picLocks noChangeAspect="1"/></p:cNvPicPr><p:nvPr/></p:nvPicPr><p:blipFill><a:blip r:embed="rId2"/><a:stretch><a:fillRect/></a:stretch></p:blipFill><p:spPr><a:xfrm><a:off x="${Math.round(x*U)}" y="${Math.round(y*U)}"/><a:ext cx="${Math.round(w*U)}" cy="${Math.round(h*U)}"/></a:xfrm><a:prstGeom prst="rect"><a:avLst/></a:prstGeom><a:ln w="9525"><a:solidFill><a:srgbClr val="BBBBBB"/></a:solidFill></a:ln></p:spPr></p:pic>`; }
            else body += box(4, 40, 260, 880, 40, '화면 그림이 아직 없습니다', 18, { mid:1, c:'B00000' }); }
        ov.push([`/ppt/slides/slide${n}.xml`, 'presentationml.slide']);
        f.push({ name:`ppt/slides/slide${n}.xml`, buf:_XML + `<p:sld ${_PA}><p:cSld><p:spTree>${_TREE}${body}</p:spTree></p:cSld><p:clrMapOvr><a:masterClrMapping/></p:clrMapOvr></p:sld>` }, { name:`ppt/slides/_rels/slide${n}.xml.rels`, buf:_rels(rel) });
    });
    const bg = '<p:bg><p:bgPr><a:solidFill><a:srgbClr val="FFFFFF"/></a:solidFill><a:effectLst/></p:bgPr></p:bg>', sc = (k, v) => `<a:${k}><a:srgbClr val="${v}"/></a:${k}>`, fnt = '<a:latin typeface="맑은 고딕"/><a:ea typeface="맑은 고딕"/><a:cs typeface=""/>', sf = '<a:solidFill><a:schemeClr val="phClr"/></a:solidFill>', ln = '<a:ln w="9525">' + sf + '</a:ln>', ef = '<a:effectStyle><a:effectLst/></a:effectStyle>';
    const theme = _XML + `<a:theme xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main" name="기본"><a:themeElements><a:clrScheme name="기본">${sc('dk1','000000')}${sc('lt1','FFFFFF')}${sc('dk2','333333')}${sc('lt2','EEEEEE')}${sc('accent1','4472C4')}${sc('accent2','ED7D31')}${sc('accent3','A5A5A5')}${sc('accent4','FFC000')}${sc('accent5','5B9BD5')}${sc('accent6','70AD47')}${sc('hlink','0563C1')}${sc('folHlink','954F72')}</a:clrScheme><a:fontScheme name="기본"><a:majorFont>${fnt}</a:majorFont><a:minorFont>${fnt}</a:minorFont></a:fontScheme><a:fmtScheme name="기본"><a:fillStyleLst>${sf.repeat(3)}</a:fillStyleLst><a:lnStyleLst>${ln.repeat(3)}</a:lnStyleLst><a:effectStyleLst>${ef.repeat(3)}</a:effectStyleLst><a:bgFillStyleLst>${sf.repeat(3)}</a:bgFillStyleLst></a:fmtScheme></a:themeElements></a:theme>`;
    const N = slides.length;
    return _zipFiles([{ name:'[Content_Types].xml', buf:_ctypes(ov) }, { name:'_rels/.rels', buf:_rels([['rId1','officeDocument','ppt/presentation.xml']]) },
        { name:'ppt/presentation.xml', buf:_XML + `<p:presentation ${_PA}><p:sldMasterIdLst><p:sldMasterId id="2147483648" r:id="rId1"/></p:sldMasterIdLst><p:sldIdLst>${slides.map((_, i) => `<p:sldId id="${256+i}" r:id="rId${i+2}"/>`).join('')}</p:sldIdLst><p:sldSz cx="${W*U}" cy="${H*U}"/><p:notesSz cx="6858000" cy="9144000"/></p:presentation>` },
        { name:'ppt/_rels/presentation.xml.rels', buf:_rels([['rId1','slideMaster','slideMasters/slideMaster1.xml'], ...slides.map((_, i) => [`rId${i+2}`, 'slide', `slides/slide${i+1}.xml`]), [`rId${N+2}`, 'theme', 'theme/theme1.xml']]) },
        { name:'ppt/slideMasters/slideMaster1.xml', buf:_XML + `<p:sldMaster ${_PA}><p:cSld>${bg}<p:spTree>${_TREE}</p:spTree></p:cSld><p:clrMap bg1="lt1" tx1="dk1" bg2="lt2" tx2="dk2" accent1="accent1" accent2="accent2" accent3="accent3" accent4="accent4" accent5="accent5" accent6="accent6" hlink="hlink" folHlink="folHlink"/><p:sldLayoutIdLst><p:sldLayoutId id="2147483649" r:id="rId1"/></p:sldLayoutIdLst></p:sldMaster>` },
        { name:'ppt/slideMasters/_rels/slideMaster1.xml.rels', buf:_rels([['rId1','slideLayout','../slideLayouts/slideLayout1.xml'],['rId2','theme','../theme/theme1.xml']]) },
        { name:'ppt/slideLayouts/slideLayout1.xml', buf:_XML + `<p:sldLayout ${_PA} type="blank"><p:cSld name="빈 화면"><p:spTree>${_TREE}</p:spTree></p:cSld><p:clrMapOvr><a:masterClrMapping/></p:clrMapOvr></p:sldLayout>` },
        { name:'ppt/slideLayouts/_rels/slideLayout1.xml.rels', buf:_rels([['rId1','slideMaster','../slideMasters/slideMaster1.xml']]) }, { name:'ppt/theme/theme1.xml', buf:theme }, ...f]);
}
const _shotPath = (k) => ['jpg','png'].map(e => path.join(KICC_SHOT_DIR, k + '.' + e)).find(p => fs.existsSync(p)) || null;
const _imgOf = (buf) => { const i = _imgInfo(buf); return i ? { ...i, buf } : null; };
function _kiccPathPptx(m, cfg, shots){
    const ymd = _yyyymmdd(), S = shots || {}, dec = (v) => v ? _imgOf(Buffer.from(String(v).replace(/^data:[^,]*,/, ''), 'base64')) : null, url = m.store ? _storeUrl(m.store.id) : '';
    return _pptx([{ cover:1, title:m.data.company + ' 결제경로', text:`${ymd.slice(0,4)}.${ymd.slice(4,6)}.${ymd.slice(6)}` }, { title:'하단 사업자 정보', text:url, img:dec(S.footer) }, { title:'상점 화면', text:url, img:dec(S.store) },
        ...KICC_SLOTS.filter(s => s[3] || _shotPath(s[0])).map(s => { const p = _shotPath(s[0]); return { title:s[1], text:s[2].replace('{ID}', cfg.testId || '-').replace('{PW}', cfg.testPw || '-'), img:p ? _imgOf(fs.readFileSync(p)) : null }; })]);
}
// ---- 설정·대상
const _mailList = (v) => [...new Set(String(v || '').split(/[;,\s]+/).filter(Boolean))], _mailOk = (v) => /^[^\s@,;<>"]+@[^\s@,;<>"]+\.[^\s@,;<>"]+$/.test(v);
function _kiccCfg(cb){
    db.all(`SELECT key,value FROM settings WHERE key LIKE 'kicc_mail_%' OR key LIKE 'kicc_review_%'`, [], (e, rows) => { const m = {}; (rows || []).forEach(r => m[r.key] = r.value);
        cb({ to:_mailList(m.kicc_mail_to || KICC_TO_DEFAULT), from:String(process.env.KICC_MAIL_FROM || m.kicc_mail_from || '').trim(), pass:String(process.env.KICC_MAIL_PASS || m.kicc_mail_pass || ''), host:String(m.kicc_mail_host || 'smtp.gmail.com').trim(), port:Number(m.kicc_mail_port) || 465, testId:m.kicc_review_id || '', testPw:m.kicc_review_pw || '', ppt:m.kicc_review_ppt !== '0' }); });
}
function _kiccCfgMissing(c){ const a = []; if (!nodemailer) a.push('서버에 메일 기능이 없습니다.'); if (!_mailOk(c.from) || !c.pass) a.push('보내는 메일 주소와 앱 비밀번호'); if (!c.to.length || !c.to.every(_mailOk)) a.push('받는 메일 주소');
    if (c.ppt) { KICC_SLOTS.filter(s => s[3] && !_shotPath(s[0])).forEach(s => a.push('화면 그림: ' + s[1])); if (!c.testId || !c.testPw) a.push('심사용 로그인 아이디와 비밀번호'); } return a; }
function _kiccTargets(names, cb){
    db.all(`SELECT m.user FROM merchant_apps m JOIN users u ON u.name=m.user WHERE m.status IN ('submitted','filing','filed') AND IFNULL(u.mid,'') IN ('','LEGACY') AND IFNULL(u.approval_status,'approved')!='rejected' ORDER BY m.submitted_at`, [], (e, rows) => {
        if (e) return cb(e); const want = (rows || []).map(r => r.user).filter(n => !names || names.includes(n)), out = [];
        const next = () => { const n = want[out.length]; if (!n) return cb(null, out); _merchantRow(n, (e2, u, a) => { if (e2 || !a) return cb(e2 || new Error('신청이 없습니다.'));
            db.get(`SELECT id, name FROM stores WHERE owner=? AND IFNULL(status,'active')='active' ORDER BY id LIMIT 1`, [n], (e3, st) => { if (e3) return cb(e3); const v = _merchantView(u, a), p = _docLocalPath(u.biz_doc);
                const issues = Object.values(v.errors); if (!a.consent_at) issues.push('정보 제공 동의가 없습니다.'); if (!st) issues.push('열려 있는 상점이 없습니다. 가맹점이 상점을 만들어야 심사용 주소가 생깁니다.');
                out.push({ user:n, data:v.data, addr:v.addr, status:a.status, submitted_at:a.submitted_at, filed_at:a.filed_at, store:st || null, issues, bizPath:p, bizBuf:null, bizExt:p ? path.extname(p) : '' }); next(); }); }); };
        next(); });
}
const _fname = (s) => String(s || '').replace(/[\\/:*?"<>|\u0000-\u001f]/g, '').replace(/\s+/g, ' ').trim().slice(0, 60) || '가맹점';
function _kiccMerchantFiles(m, cfg, shots, used){
    let n = _fname(m.data.company); if (used.has(n)) n = _fname(n + '_' + m.user); used.add(n); m.bizBuf = m.bizPath ? fs.readFileSync(m.bizPath) : null;
    const f = [{ name:`KICC심사요청서_${n}.xlsx`, buf:_kiccReviewXlsx(m, cfg) }]; if (cfg.ppt) f.push({ name:`${n}_결제경로.pptx`, buf:_kiccPathPptx(m, cfg, shots) }); if (m.bizBuf) f.push({ name:`사업자등록증_${n}${m.bizExt}`, buf:m.bizBuf }); m.bizBuf = null; return f;
}
const _kiccSummaryFile = (list) => ({ name:`취합본_${KICC_SENDER}_${_yyyymmdd()}.xlsx`, buf:_kiccSummaryXlsx(list) });
const _dbRun = (q, p) => new Promise((ok, no) => db.run(q, p || [], function (e) { e ? no(e) : ok(this); })), _dbAll = (q, p) => new Promise((ok, no) => db.all(q, p || [], (e, r) => e ? no(e) : ok(r || [])));
async function _kiccMark(users, from, to, by, extra){
    const now = new Date().toISOString(), done = [];
    for (const u of users) { const [a] = await _dbAll(`SELECT history FROM merchant_apps WHERE user=?`, [u]); if (!a) continue; const h = _parseJson(a.history, []); h.push({ at:now, by, status:to, ...(extra || {}) });
        const r = await _dbRun(`UPDATE merchant_apps SET status=?, filed_at=CASE WHEN ?='filed' THEN ? WHEN ?='submitted' THEN NULL ELSE filed_at END, kicc=CASE WHEN ?='submitted' THEN NULL ELSE kicc END, updated_at=?, history=? WHERE user=? AND status IN (${from.map(() => '?').join()})`, [to, to, now, to, to, now, JSON.stringify(h.slice(-50)), u, ...from]); if (r.changes) done.push(u); }
    return done;
}
let _kiccBusy = false;
app.get('/api/admin/kicc-ready', (req, res) => {
    if (!requireAdmin(req, res)) return; res.set('Cache-Control', 'no-store');
    _kiccCfg(c => _kiccTargets(null, async (e, list) => { if (e) return res.status(500).json({ error:e.message }); let batches = []; try { batches = await _dbAll(`SELECT id, at, by, users, recipients, status, note FROM kicc_batches ORDER BY id DESC LIMIT 10`); } catch (_) {}
        res.json({ cfg:{ to:c.to.join('; '), from:c.from, pass_set:!!c.pass, host:c.host, port:c.port, test_id:c.testId, test_pw_set:!!c.testPw, ppt:c.ppt }, missing:_kiccCfgMissing(c), slots:KICC_SLOTS.map(s => ({ k:s[0], t:s[1], must:!!s[3], set:!!_shotPath(s[0]) })), busy:_kiccBusy,
            rows:list.map(m => ({ user:m.user, company:m.data.company, status:m.status, submitted_at:m.submitted_at, filed_at:m.filed_at, store:m.store && m.store.id, issues:m.issues, pdf:!!m.bizExt && !/\.(jpg|png)$/.test(m.bizExt) })), batches:batches.map(b => ({ ...b, users:_parseJson(b.users, []) })) }); }));
});
app.post('/api/admin/kicc-config', async (req, res) => {
    if (!requireAdmin(req, res)) return; const b = req.body || {}, to = _mailList(b.to), bad = to.find(x => !_mailOk(x)), S = (k, v) => _dbRun(`INSERT INTO settings (key,value) VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value`, [k, String(v)]);
    if (!to.length || bad) return res.status(400).json({ error: bad ? '받는 주소를 확인해 주세요: ' + bad : '받는 주소를 적어 주세요.' }); if (b.from && !_mailOk(String(b.from).trim())) return res.status(400).json({ error:'보내는 주소를 확인해 주세요.' });
    try { await S('kicc_mail_to', to.join('; ')); await S('kicc_mail_from', String(b.from || '').trim()); await S('kicc_mail_host', String(b.host || '').trim() || 'smtp.gmail.com'); await S('kicc_mail_port', Number(b.port) || 465); await S('kicc_review_id', String(b.test_id || '').trim()); await S('kicc_review_ppt', b.ppt === false ? '0' : '1');
        if (b.pass) await S('kicc_mail_pass', String(b.pass).replace(/\s/g, '')); if (b.test_pw) await S('kicc_review_pw', b.test_pw); res.json({ success:true }); } catch (e) { res.status(500).json({ error:e.message }); }
});
app.post('/api/admin/kicc-shot', (req, res) => {
    if (!requireAdmin(req, res)) return; const k = String((req.body && req.body.slot) || ''); if (!KICC_SLOTS.some(s => s[0] === k)) return res.status(400).json({ error:'화면 종류가 올바르지 않습니다.' });
    const buf = Buffer.from(String(req.body.b64 || '').replace(/^data:[^,]*,/, ''), 'base64'), i = _imgInfo(buf); if (!i || buf.length > 5 * 1024 * 1024) return res.status(400).json({ error:'5MB 이하 JPG·PNG 그림만 올릴 수 있습니다.' });
    try { fs.mkdirSync(KICC_SHOT_DIR, { recursive:true }); const old = _shotPath(k), p = path.join(KICC_SHOT_DIR, k + '.' + i.ext); fs.writeFileSync(p, buf); if (old && old !== p) fs.unlinkSync(old); res.json({ success:true }); } catch (e) { res.status(500).json({ error:e.message }); }
});
app.get('/api/admin/kicc-shot/:slot', (req, res) => { if (!requireAdmin(req, res)) return; const p = KICC_SLOTS.some(s => s[0] === req.params.slot) && _shotPath(req.params.slot); if (!p) return res.status(404).json({ error:'그림이 없습니다.' }); res.set('Cache-Control', 'no-store'); res.type(path.extname(p)); res.send(fs.readFileSync(p)); });
// 직접 보낸 경우·전송 확인이 안 된 경우 상태를 맞춘다
app.post('/api/admin/kicc-mark', async (req, res) => {
    const me = requireAdmin(req, res); if (!me) return; const u = (Array.isArray(req.body && req.body.users) ? req.body.users : []).map(String), to = req.body && req.body.to; if (!u.length || !['filed','submitted'].includes(to)) return res.status(400).json({ error:'가맹점을 골라 주세요.' }); if (_kiccBusy) return res.status(409).json({ error:'접수 메일을 보내는 중입니다.' });
    try { res.json({ success:true, done:await _kiccMark(u, to === 'filed' ? ['submitted','filing'] : ['filing','filed'], to, me, { manual:true }) }); } catch (e) { res.status(500).json({ error:e.message }); }
});
// mode: zip(내려받기) · test(보내는 주소로 시험) · send(KICC에 접수)
app.post('/api/admin/kicc-file', (req, res) => {
    const me = requireAdmin(req, res); if (!me) return; const b = req.body || {}, mode = b.mode, names = (Array.isArray(b.users) ? b.users : []).map(String), shots = b.shots || {}; res.set('Cache-Control', 'no-store');
    if (!['zip','test','send'].includes(mode) || !names.length) return res.status(400).json({ error:'가맹점을 골라 주세요.' }); if (names.length > 30) return res.status(400).json({ error:'한 번에 30곳까지 보낼 수 있습니다.' }); if (_kiccBusy) return res.status(409).json({ error:'다른 접수를 처리하는 중입니다. 잠시 뒤 다시 눌러 주세요.' }); _kiccBusy = true;
    const end = (code, j) => { _kiccBusy = false; res.status(code).json(j); };
    _kiccCfg(cfg => _kiccTargets(names, async (e, list) => {
        try {
            if (e) return end(500, { error:e.message }); if (list.length !== names.length) return end(409, { error:'목록이 바뀌었습니다. 새로 고친 뒤 다시 골라 주세요.' });
            if (mode !== 'zip') { const miss = _kiccCfgMissing(cfg).filter(x => mode === 'send' || /메일 주소|메일 기능/.test(x)); if (miss.length) return end(400, { error:'먼저 채워 주세요: ' + miss.join(', ') }); }
            if (mode === 'send') { const bad = list.find(m => m.issues.length || m.status !== 'submitted'); if (bad) return end(409, { error:bad.data.company + ': ' + (bad.issues[0] || '이미 접수했거나 확인이 필요한 신청입니다.') });
                const ns = cfg.ppt && list.find(m => !shots[m.user] || !_imgInfo(Buffer.from(String(shots[m.user].footer || '').replace(/^data:[^,]*,/, ''), 'base64')) || !_imgInfo(Buffer.from(String(shots[m.user].store || '').replace(/^data:[^,]*,/, ''), 'base64'))); if (ns) return end(400, { error:ns.data.company + ': 상점 화면 그림을 만들지 못했습니다.' }); }
            const used = new Set(), groups = []; let g = null, size = 0;
            for (const m of list) { const f = _kiccMerchantFiles(m, cfg, shots[m.user], used), z = f.reduce((a, x) => a + x.buf.length, 0); if (mode !== 'zip' && z > KICC_MAIL_MAX) return end(400, { error:m.data.company + ': 첨부가 너무 큽니다. 사업자등록증을 작은 파일로 바꿔 주세요.' }); if (!g || (mode !== 'zip' && size + z > KICC_MAIL_MAX)) { g = { list:[], files:[] }; groups.push(g); size = 0; } g.list.push(m); g.files.push(...f); size += z; await new Promise(r => setImmediate(r)); }
            groups.forEach(x => x.files.unshift(_kiccSummaryFile(x.list)));
            if (mode === 'zip') { const buf = _zipFiles(groups[0].files); _kiccBusy = false; console.log('📮 KICC 서류 내려받기', me, names.length + '곳'); return res.type('application/zip').send(buf); }
            const tr = nodemailer.createTransport({ host:cfg.host, port:cfg.port, secure:cfg.port === 465, requireTLS:cfg.port !== 465 && !/^(127\.0\.0\.1|localhost)$/.test(cfg.host), auth:{ user:cfg.from, pass:cfg.pass }, connectionTimeout:20000, socketTimeout:120000 }), sent = [];
            for (let i = 0; i < groups.length; i++) {
                const x = groups[i], us = x.list.map(m => m.user), to = mode === 'test' ? [cfg.from] : cfg.to; let bid = null, tail = false;
                if (mode === 'send') { const got = await _kiccMark(us, ['submitted'], 'filing', me); if (got.length !== us.length) { await _kiccMark(got, ['filing'], 'submitted', me); return end(409, { error:'그사이 신청 내용이 바뀌었습니다. 다시 확인해 주세요.', sent }); } bid = (await _dbRun(`INSERT INTO kicc_batches (at,by,users,recipients,status) VALUES (?,?,?,?,'sending')`, [new Date().toISOString(), me, JSON.stringify(us), to.join('; ')])).lastID; }
                try {
                    const info = await tr.sendMail({ from:{ name:KICC_SENDER, address:cfg.from }, to, subject:`${mode === 'test' ? '[시험] ' : ''}[${KICC_SENDER}] 신규 가맹점 접수 및 카드사 심사 요청 ${us.length}건${groups.length > 1 ? ` (${i+1}/${groups.length})` : ''}`,
                        text:`안녕하세요. ${KICC_SENDER}입니다.\n\n신규 가맹점 ${us.length}건의 접수와 카드사 심사를 요청드립니다.\n\n${x.list.map((m, k) => `${k+1}. ${m.data.company} (${_bizFmt(m.data.biz_no)})`).join('\n')}\n\n첨부\n- 취합본\n- 가맹점별 카드사 심사요청서${cfg.ppt ? ', 결제경로' : ''}, 사업자등록증 사본\n\n확인 후 전자계약 발송을 부탁드립니다.\n감사합니다.`,
                        attachments:x.files.map((f, k) => ({ filename:f.name, content:k < x.files.length - 1 ? f.buf : new (require('stream').Readable)({ read(){ tail = true; this.push(f.buf); this.push(null); } }) })) });   // 마지막 첨부까지 읽혔는지 표시
                    const rej = info.rejected || []; if (mode === 'send') { await _kiccMark(us, ['filing'], 'filed', me, { batch:bid }); await _dbRun(`UPDATE kicc_batches SET status='sent', note=? WHERE id=?`, [rej.length ? '받지 못한 주소: ' + rej.join(', ') : '', bid]); } sent.push(...us); if (rej.length) console.warn('KICC 메일 일부 거절', rej.length);
                } catch (err) {
                    // 본문을 다 넘긴 뒤 끊기면 도착했을 수 있다 → 자동으로 되돌리지 않고 관리자가 확인한다
                    const unsure = tail && !(err && (err.responseCode || ['EAUTH','EENVELOPE'].includes(err.code))), msg = err && err.code === 'EAUTH' ? '메일 로그인에 실패했습니다. 보내는 주소와 앱 비밀번호를 확인해 주세요.' : (err && err.message) || '메일을 보내지 못했습니다.';
                    if (mode === 'send') { if (!unsure) await _kiccMark(us, ['filing'], 'submitted', me, { note:'전송 실패' }); await _dbRun(`UPDATE kicc_batches SET status=?, note=? WHERE id=?`, [unsure ? 'unsure' : 'failed', msg, bid]); }
                    return end(400, { error:msg + (mode === 'send' && unsure ? ' 메일이 도착했는지 보낸 편지함에서 확인해 주세요.' : '') + (sent.length ? ` 앞의 ${sent.length}곳은 보냈습니다.` : ''), sent });
                }
            }
            console.log('📮 KICC', mode === 'test' ? '시험 메일' : '접수', me, sent.length + '곳'); end(200, { success:true, sent, to: mode === 'test' ? cfg.from : cfg.to.join('; ') });
        } catch (x) { console.error('KICC 접수 오류:', x.message); if (!res.headersSent) end(500, { error:x.message }); else _kiccBusy = false; }
    }));
});
// ---- 상점 하단 사업자 정보: 신청을 제출하며 공개에 동의한 가맹점만
const KICC_PUBLIC = ['submitted','filing','filed'];
function _storeBiz(id, cb){
    db.get(`SELECT s.id, s.name, s.owner, s.logo, s.description, s.background, m.data, m.status mst, m.consent_at, u.mid FROM stores s LEFT JOIN merchant_apps m ON m.user=s.owner LEFT JOIN users u ON u.name=s.owner WHERE s.id=? AND IFNULL(s.status,'active')='active'`, [id], (e, s) => {
        if (e || !s) return cb(e, null, null); const d = s.consent_at && (KICC_PUBLIC.includes(s.mst) || (s.mid && s.mid !== 'LEGACY')) ? _parseJson(s.data, null) : null;
        cb(null, s, d ? [['상호', d.company], ['대표자', d.ceo], ['사업자등록번호', _bizFmt(d.biz_no)], ['주소', [_kiccAddr(d.addr).full, d.addr_detail].filter(Boolean).join(', ')], ['전화', _telFmt(d.biz_phone)], ['이메일', d.email]].filter(x => x[1]) : null); });
}
app.get('/api/store/:id/biz', (req, res) => _storeBiz(req.params.id, (e, s, b) => res.json({ biz:b || [] })));
app.get('/store/:id', (req, res) => _storeBiz(req.params.id, (e, s, b) => {
    res.set({ 'Cache-Control':'no-store', 'X-Content-Type-Options':'nosniff', 'Content-Security-Policy':"default-src 'none'; img-src 'self' https: data:; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'" });
    const page = (t, body) => `<!DOCTYPE html><html lang="ko"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${_x(t)}</title><style>*{box-sizing:border-box}body{margin:0;min-height:100vh;display:flex;flex-direction:column;background:#f6f7f9;color:#1d2129;font-family:"Malgun Gothic","Apple SD Gothic Neo",sans-serif;line-height:1.6}header{background:#fff;border-bottom:1px solid #e4e6ea}.in{width:100%;max-width:1080px;margin:0 auto;padding:22px 20px}.hd{display:flex;align-items:center;gap:14px}.hd img{width:52px;height:52px;border-radius:50%;object-fit:cover}h1{margin:0;font-size:23px}.hd p{margin:2px 0 0;color:#5b626e;font-size:14px}.go{margin-left:auto;flex:none;background:#1d2129;color:#fff;text-decoration:none;padding:10px 18px;border-radius:8px;font-weight:700;font-size:14px}main{flex:1}.pl{display:grid;grid-template-columns:repeat(auto-fill,minmax(220px,1fr));gap:16px}.p{background:#fff;border:1px solid #e4e6ea;border-radius:10px;overflow:hidden}.p .im{height:150px;background:#eceef1;display:flex;align-items:center;justify-content:center;color:#8a919c;font-size:13px}.p img{width:100%;height:150px;object-fit:cover;display:block}.p div.t{padding:12px 14px}.p b{display:block;font-size:15px}.p span{color:#5b626e;font-size:14px}footer{background:#fff;border-top:1px solid #e4e6ea;font-size:13.5px;color:#424955}footer h2{font-size:14px;margin:0 0 8px;color:#1d2129}dl{margin:0;display:grid;grid-template-columns:auto 1fr;gap:3px 16px}dt{color:#767d89}dd{margin:0;word-break:break-word}@media(max-width:560px){.hd{flex-wrap:wrap}.go{margin:0;width:100%;text-align:center}}</style></head><body>${body}</body></html>`;
    if (e || !s) return res.status(404).type('html').send(page('상점을 찾을 수 없습니다', '<main><div class="in"><h1>상점을 찾을 수 없습니다</h1><p>주소를 다시 확인해 주세요.</p></div></main>'));
    const src = (u) => /^(data:image\/(png|jpe?g|webp|gif);base64,|https:\/\/|\/(?!\/))/i.test(u || '') ? _x(u) : '';
    db.all(`SELECT name, thumbnail, price_original, rx_form FROM products WHERE storeId=? ORDER BY id DESC LIMIT 24`, [s.id], (e2, ps) => res.type('html').send(page(s.name, `<header><div class="in hd">${src(s.logo) ? `<img src="${src(s.logo)}" alt="">` : ''}<div><h1>${_x(s.name)}</h1>${s.description ? `<p>${_x(String(s.description).replace(/<[^>]*>/g, ' ').slice(0, 200))}</p>` : ''}</div><a class="go" href="/?store=${encodeURIComponent(s.id)}">로그인하고 주문하기</a></div></header><main><div class="in"><div class="pl">${(ps || []).map(p => `<div class="p">${src(p.thumbnail) ? `<img src="${src(p.thumbnail)}" alt="">` : '<div class="im">상품 사진 없음</div>'}<div class="t"><b>${_x(p.name)}</b><span>${Number(p.price_original) > 0 ? Number(p.price_original).toLocaleString('ko-KR') + '원' : p.rx_form ? '의뢰 내용에 따라 금액이 정해집니다' : '가격 문의'}</span></div></div>`).join('') || '<p>등록된 상품이 없습니다.</p>'}</div></div></main><footer><div class="in"><h2>사업자 정보</h2>${b ? `<dl>${b.map(([k, v]) => `<dt>${k}</dt><dd>${_x(v)}</dd>`).join('')}</dl>` : '등록된 사업자 정보가 없습니다.'}</div></footer>`)));
}));
// ---- 엑셀(.xlsx) 읽기: 보이는 시트의 칸 값만 글자로 꺼낸다. 수식·매크로·바깥 연결은 다루지 않는다
function _unzip(b, want, max){
    let e = -1; for (let i = b.length - 22; i >= Math.max(0, b.length - 66000); i--) if (b.readUInt32LE(i) === 0x06054b50) { e = i; break; } if (e < 0) throw new Error('엑셀 파일이 아니거나 깨진 파일입니다.');
    const out = {}; let p = b.readUInt32LE(e + 16), left = max || 80 * 1024 * 1024;
    for (let n = b.readUInt16LE(e + 10); n > 0; n--) { if (p + 46 > b.length || b.readUInt32LE(p) !== 0x02014b50) throw new Error('엑셀 파일이 깨져 있습니다.'); const m = b.readUInt16LE(p + 10), cs = b.readUInt32LE(p + 20), nl = b.readUInt16LE(p + 28), at = b.readUInt32LE(p + 42), name = b.toString('utf8', p + 46, p + 46 + nl).replace(/\\/g, '/'); p += 46 + nl + b.readUInt16LE(p + 30) + b.readUInt16LE(p + 32);
        if (!want(name)) continue; if (at + 30 > b.length) throw new Error('엑셀 파일이 깨져 있습니다.'); const s = at + 30 + b.readUInt16LE(at + 26) + b.readUInt16LE(at + 28), z = b.subarray(s, s + cs); if (left <= 0) throw new Error('엑셀 파일이 너무 큽니다.');
        const r = m === 0 ? z : m === 8 ? zlib.inflateRawSync(z, { maxOutputLength:left }) : null; if (!r) throw new Error('읽을 수 없는 방식으로 압축된 파일입니다.'); left -= r.length; out[name] = r.toString('utf8'); }
    return out;
}
const _unx = (s) => String(s || '').replace(/&(?:#x([0-9a-f]+)|#(\d+)|(lt|gt|amp|quot|apos));/gi, (_, h, d, n) => n ? { lt:'<', gt:'>', amp:'&', quot:'"', apos:"'" }[n.toLowerCase()] : String.fromCodePoint(Math.min(0x10ffff, h ? parseInt(h, 16) : +d))).replace(/_x000D_/g, '');
function _readXlsx(b){
    if (b.length > 8 && b.readUInt32BE(0) === 0xd0cf11e0) throw new Error('암호가 걸렸거나 옛 형식(.xls)입니다. 엑셀에서 연 뒤 암호 없이 .xlsx로 저장해 올려 주세요.');
    const f = _unzip(b, n => /^xl\/(workbook\.xml|_rels\/workbook\.xml\.rels|sharedStrings\.xml|worksheets\/[^/]+\.xml)$/.test(n)), wb = f['xl/workbook.xml']; if (!wb) throw new Error('엑셀 파일이 아닙니다.');
    const at = (t, k) => { const m = t.match(new RegExp('(?:^|\\s)' + k + '="([^"]*)"')); return m ? _unx(m[1]) : ''; }, text = (x) => _unx([...x.replace(/<(?:\w+:)?rPh[\s>][\s\S]*?<\/(?:\w+:)?rPh>/g, '').matchAll(/<(?:\w+:)?t(?:\s[^>]*)?>([\s\S]*?)<\/(?:\w+:)?t>/g)].map(m => m[1]).join(''));
    const rel = {}; for (const m of (f['xl/_rels/workbook.xml.rels'] || '').matchAll(/<(?:\w+:)?Relationship\s([^>]*)>/g)) rel[at(m[1], 'Id')] = at(m[1], 'Target').replace(/^\/?(xl\/)?/, 'xl/');
    const ss = [...(f['xl/sharedStrings.xml'] || '').matchAll(/<(?:\w+:)?si(?:\s[^>]*)?>([\s\S]*?)<\/(?:\w+:)?si>/g)].map(m => text(m[1])), out = [];
    for (const m of wb.matchAll(/<(?:\w+:)?sheet\s([^>]*)>/g)) { if (/hidden/i.test(at(m[1], 'state'))) continue; const x = f[rel[at(m[1], 'r:id')]]; if (!x) continue; const rows = [];
        for (const r of x.matchAll(/<(?:\w+:)?row\s([^>]*[^/])>([\s\S]*?)<\/(?:\w+:)?row>/g)) { const n = +at(r[1], 'r'), row = []; if (!(n > 0 && n <= 20000)) continue;
            for (const c of r[2].matchAll(/<(?:\w+:)?c\s([^>]*?)(?:\/>|>([\s\S]*?)<\/(?:\w+:)?c>)/g)) { const L = at(c[1], 'r').match(/^[A-Z]+/); if (!L || L[0].length > 2 || !c[2]) continue; const i = [...L[0]].reduce((s, q) => s * 26 + q.charCodeAt(0) - 64, 0) - 1, t = at(c[1], 't'), v = (c[2].match(/<(?:\w+:)?v(?:\s[^>]*)?>([\s\S]*?)<\/(?:\w+:)?v>/) || [])[1]; if (!t || t === 'n') (row.num = row.num || {})[i] = 1; row[i] = (t === 's' ? ss[+v] || '' : t === 'inlineStr' ? text(c[2]) : t === 'e' ? '' : _unx(v)).trim(); }
            rows[n - 1] = row; }
        out.push({ name:at(m[1], 'name'), rows }); }
    return out;
}
// ============================================================================================
// 📋 [KICC 진행] 접수 뒤 단계(전자계약 문자 → 계약 → 카드사 심사 → MID)와 재촉, KICC가 매주 보내는 취합본 반영
//   진행 정보는 merchant_apps.kicc(JSON)에 둔다. 상태는 'filed' 그대로라 수정 잠금과 상점 하단 표시가 바뀌지 않는다.
//   재촉과 반영은 관리자가 눌러야만 된다. 취합본에 섞인 다른 업체의 줄은 저장하지도 돌려주지도 않는다.
// ============================================================================================
const KICC_SIGN_DAYS = 7;   // 문자를 받은 날을 포함해 7일. 하루를 넉넉히 보고 알린다
const _dAdd = (ymd, n) => new Date(Date.UTC(+ymd.slice(0,4), +ymd.slice(4,6) - 1, +ymd.slice(6,8) + n)).toISOString().slice(0,10).replace(/-/g, '');
const _dDiff = (a, b) => Math.round((Date.UTC(+a.slice(0,4), +a.slice(4,6) - 1, +a.slice(6,8)) - Date.UTC(+b.slice(0,4), +b.slice(4,6) - 1, +b.slice(6,8))) / 864e5);
const _kstYmd = (iso) => iso ? new Date(new Date(iso).getTime() + 324e5).toISOString().slice(0,10).replace(/-/g, '') : '';
const _hasMid = (mid) => !!mid && mid !== 'LEGACY';
function _kiccState(a, mid){
    const k = _parseJson(a && a.kicc, {}), sent = [k.sms, k.resms].filter(Boolean).sort().pop() || '', due = sent ? _dAdd(sent, KICC_SIGN_DAYS - 1) : '', left = due ? _dDiff(due, _yyyymmdd()) : null;
    const stage = _hasMid(mid) ? 'open' : !a ? 'none' : a.status !== 'filed' ? a.status : k.review === 'reject' ? 'hold' : k.contract ? (k.review === 'pass' ? 'mid' : 'review') : !sent ? 'sms' : left < 0 ? 'late' : 'sign';
    return { k, sent, due, left, stage };
}
const _guidePath = (kind) => path.join(KICC_SHOT_DIR, 'guide_' + (kind === 'corp' ? 'corp' : 'personal') + '.pdf');
// 준비 서류: KICC 전자계약 매뉴얼(2022.01) 기준
const _signDocs = (d) => ['사업자등록증명원(사업자등록증은 안 됩니다)', '대표자 신분증', '입금계좌 사본', ...(d.kind === 'corp' ? ['법인등기부등본', '실제 소유 확인 서류(주주명부, 출자자·출연자명부, 정관·규약, 주식 등 변동상황 명세서 중 하나)'] : []), ...(d.agent_phone ? ['대리인 위임장', d.kind === 'corp' ? '법인인감증명서' : '개인인감증명서'] : [])];
function _kiccProgress(u, a, d){
    if (!a || !['filed'].includes(a.status)) return null; const s = _kiccState(a, u.mid), p = _digits(d.agent_phone || d.ceo_phone);
    return { stage:s.stage, filed_at:a.filed_at, sent:s.sent, due:s.due, left:s.left, contract:s.k.contract || '', review:s.k.review || '', said_done:s.k.said_done || '', ask_resend:s.k.ask_resend || '', phone:p ? p.slice(0,3) + '-****-' + p.slice(-4) : '', docs:_signDocs(d), guide:fs.existsSync(_guidePath(d.kind)) };
}
// 진행 정보 고치기: 그사이 바뀌었으면 다시 읽어 고친다. fn이 false를 주면 그만둔다
async function _kiccPut(user, by, fn, hist){
    for (let i = 0; i < 4; i++) { const [a] = await _dbAll(`SELECT status, kicc, history FROM merchant_apps WHERE user=?`, [user]); if (!a || a.status !== 'filed') return false;
        const k = _parseJson(a.kicc, {}); if (fn(k) === false) return false; const now = new Date().toISOString(), h = _parseJson(a.history, []); if (hist) h.push({ at:now, by, ...hist });
        const r = await _dbRun(`UPDATE merchant_apps SET kicc=?, history=?, updated_at=? WHERE user=? AND status='filed' AND IFNULL(kicc,'')=? AND IFNULL(history,'')=?`, [JSON.stringify(k), JSON.stringify(h.slice(-50)), now, user, a.kicc || '', a.history || '']); if (r.changes) return true; }
    return false;
}
function _kiccSet(k, set){
    const old = [k.sms, k.resms].filter(Boolean).sort().pop() || ''; ['sms','resms','contract','review','review_at','issued','note','memo'].forEach(x => { if (set[x] !== undefined) { if (set[x]) k[x] = set[x]; else delete k[x]; } });
    const now = [k.sms, k.resms].filter(Boolean).sort().pop() || ''; if (now > old) { delete k.ask_resend; delete k.said_done; } if (k.contract) { delete k.ask_resend; delete k.said_done; }
}
// MID 등록 = 결제 열림. 다른 회원이 쓰는 번호면 막는다
async function _kiccMid(user, mid, by){
    if (!/^[A-Za-z0-9_\-]{3,40}$/.test(mid)) throw new Error('MID는 영문·숫자 3~40자로 입력해 주세요.'); const dup = await _dbAll(`SELECT name FROM users WHERE mid=? AND name<>?`, [mid, user]); if (dup.length) throw new Error('다른 회원이 이미 쓰는 MID입니다.');
    const now = new Date().toISOString(), r = await _dbRun(`UPDATE users SET mid=?, mid_issued_at=?, approval_status='approved' WHERE name=? AND IFNULL(mid,'') IN ('','LEGACY') AND EXISTS (SELECT 1 FROM merchant_apps m WHERE m.user=users.name AND m.status='filed')`, [mid, now, user]); if (!r.changes) throw new Error('접수한 가맹점이 아니거나 이미 MID가 있습니다.');
    const [a] = await _dbAll(`SELECT history FROM merchant_apps WHERE user=?`, [user]), h = _parseJson(a && a.history, []); h.push({ at:now, by, status:'mid' }); await _dbRun(`UPDATE merchant_apps SET rrn_enc=NULL, history=?, updated_at=? WHERE user=?`, [JSON.stringify(h.slice(-50)), now, user]);
}
const _kiccBoardRows = () => _dbAll(`SELECT m.user, m.status, m.data, m.note, m.submitted_at, m.filed_at, m.updated_at, m.kicc, u.mid, u.mid_issued_at FROM merchant_apps m JOIN users u ON u.name=m.user WHERE m.status IN ('returned','submitted','filing','filed') AND IFNULL(u.approval_status,'approved')!='rejected'`);
app.get('/api/admin/kicc-board', async (req, res) => {
    if (!requireAdmin(req, res)) return; res.set('Cache-Control', 'no-store');
    try { const rows = await _kiccBoardRows(), cnt = async (q) => new Map((await _dbAll(q).catch(() => [])).map(r => [r.n, r.c])), app_ = await cnt(`SELECT userName n, COUNT(*) c FROM fcm_tokens GROUP BY userName`), web = await cnt(`SELECT userName n, COUNT(*) c FROM push_subs WHERE IFNULL(isApp,0)=0 GROUP BY userName`), [last] = await _dbAll(`SELECT value FROM settings WHERE key='kicc_reply_last'`), [dr] = await _dbAll(`SELECT COUNT(*) c FROM merchant_apps m JOIN users u ON u.name=m.user WHERE m.status='draft' AND IFNULL(u.mid,'') IN ('','LEGACY')`);
        const own = KICC_OWN && PG_PROVIDER === 'kicc', okm = own ? new Set((await _dbAll(`SELECT mid, user FROM merchant_pay WHERE ok_mode=?`, [KICC_MODE])).map(x => x.mid + '|' + x.user)) : null;
        res.json({ own, today:_yyyymmdd(), draft:dr ? dr.c : 0, last:last ? _parseJson(last.value, null) : null, guides:{ personal:fs.existsSync(_guidePath('personal')), corp:fs.existsSync(_guidePath('corp')) },
            rows:rows.map(a => { const d = _parseJson(a.data, {}), s = _kiccState(a, a.mid), k = s.k; return { user:a.user, company:d.company || a.user, kind:d.kind, biz_no:_bizFmt(d.biz_no), phone:_telFmt(d.agent_phone || d.ceo_phone), stage:s.stage, status:a.status, submitted_at:a.submitted_at, filed_at:a.filed_at, updated_at:a.updated_at, sent:s.sent, due:s.due, left:s.left, sms:k.sms || '', resms:k.resms || '', contract:k.contract || '', review:k.review || '', review_at:k.review_at || '', issued:!!k.issued, note:k.note || '', memo:k.memo || '', said_done:k.said_done || '', ask_resend:k.ask_resend || '', nudges:(k.nudges || []).slice(-5), returned:a.status === 'returned' ? a.note : '', mid:_hasMid(a.mid) ? a.mid : '', pay_wait:!!okm && _hasMid(a.mid) && !okm.has(a.mid + '|' + a.user), mid_at:a.mid_issued_at, reach:app_.has(a.user) || web.has(a.user) || APP_ONLINE.get(a.user) > 0 }; }) });
    } catch (e) { res.status(500).json({ error:e.message }); }
});
app.post('/api/admin/kicc-progress', async (req, res) => {
    const me = requireAdmin(req, res); if (!me) return; const b = req.body || {}, user = String(b.user || ''), x = b.set || {}, set = {}, today = _yyyymmdd();
    for (const [f, n] of [['sms','문자 보낸 날'],['resms','다시 보낸 날'],['contract','계약을 마친 날']]) if (x[f] !== undefined) { const v = _digits(x[f]); if (v && (!_ymdOk(v) || v > today)) return res.status(400).json({ error:n + '을 확인해 주세요.' }); set[f] = v; }
    if (x.review !== undefined) { if (!['','pass','reject'].includes(x.review)) return res.status(400).json({ error:'심사 결과를 골라 주세요.' }); set.review = x.review; set.review_at = x.review ? today : ''; } if (x.memo !== undefined) set.memo = String(x.memo).trim().slice(0, 500);
    const mid = String(b.mid || '').trim();
    try { if (!await _kiccPut(user, me, k => { if (set.review === (k.review || '')) delete set.review_at; _kiccSet(k, set); }, { status:'progress' })) return res.status(409).json({ error:'KICC에 접수한 가맹점만 고칠 수 있습니다.' }); if (mid) await _kiccMid(user, mid, me); res.json({ success:true }); } catch (e) { res.status(400).json({ error:e.message }); }
});
// 재촉: 우리 회원에게 앱·브라우저 알림을 보내고, 화면을 열어 둔 회원에게는 바로 안내 줄을 띄운다
app.post('/api/admin/kicc-nudge', async (req, res) => {
    const me = requireAdmin(req, res); if (!me) return; const users = [...new Set((Array.isArray(req.body && req.body.users) ? req.body.users : []).map(String))].slice(0, 100); if (!users.length) return res.status(400).json({ error:'가맹점을 골라 주세요.' }); const sent = [], none = [], skip = [];
    try { const rows = new Map((await _kiccBoardRows()).map(a => [a.user, a]));
        for (const u of users) { const a = rows.get(u), s = a && _kiccState(a, a.mid); if (!s || !['sign','late'].includes(s.stage)) { skip.push(u); continue; } const now = Date.now();
            const ok = await _kiccPut(u, me, k => { const n = k.nudges || []; if (k.contract || n.some(x => now - new Date(x.at).getTime() < 6e5)) return false; k.nudges = [...n, { at:new Date(now).toISOString(), by:me }].slice(-20); }, { status:'nudge' }); if (!ok) { skip.push(u); continue; }
            const day = `${+s.due.slice(4,6)}월 ${+s.due.slice(6)}일`, body = s.stage === 'late' ? '전자계약 기한이 지났습니다. [카드결제 신청]에서 문자를 다시 요청해 주세요.' : `${day}까지 전자계약을 마쳐 주세요. KICC가 보낸 문자의 링크에서 진행합니다.`, push = { title:'카드결제 전자계약 안내', body, tag:'merchant-app' };
            const [c] = await _dbAll(`SELECT (SELECT COUNT(*) FROM fcm_tokens WHERE userName=?) + (SELECT COUNT(*) FROM push_subs WHERE userName=? AND IFNULL(isApp,0)=0) c`, [u, u]).catch(() => [{ c:0 }]), live = !!(io.sockets.adapter.rooms.get('user:' + u) || {}).size;
            try { sendPushToUser(u, push); } catch (_) {} try { io.to('user:' + u).emit('merchant_notice', push); } catch (_) {} (c.c || live ? sent : none).push(u); }
        console.log('🔔 전자계약 재촉', me, sent.length + '곳, 알림 못 받는 곳 ' + none.length); res.json({ success:true, sent, none, skip });
    } catch (e) { res.status(500).json({ error:e.message, sent, none, skip }); }
});
// 가맹점: 계약을 마쳤다고 알리거나 문자를 다시 요청한다(KICC 확인 전에는 계약 완료로 보지 않는다)
app.post('/api/merchant/contract', async (req, res) => {
    const me = requireUser(req, res); if (!me) return; const act = req.body && req.body.act; if (!['done','undone','resend'].includes(act)) return res.status(400).json({ error:'요청이 올바르지 않습니다.' });
    try { const [u] = await _dbAll(`SELECT mid FROM users WHERE name=?`, [me]); if (u && _hasMid(u.mid)) return res.status(409).json({ error:'이미 카드결제를 받을 수 있습니다.' });
        const ok = await _kiccPut(me, me, k => { if (k.contract || !(k.sms || k.resms || act === 'resend')) return false; const t = new Date().toISOString(); if (act === 'done') { k.said_done = t; delete k.ask_resend; } else if (act === 'undone') delete k.said_done; else { k.ask_resend = t; delete k.said_done; } }, { status:'said_' + act }); ok ? res.json({ success:true }) : res.status(409).json({ error:'지금은 할 수 없습니다. 화면을 닫았다가 다시 열어 주세요.' });
    } catch (e) { res.status(500).json({ error:e.message }); }
});
app.get('/api/merchant/guide', (req, res) => {
    const me = requireUser(req, res); if (!me) return; const send = (kind) => { const p = _guidePath(kind); if (!fs.existsSync(p)) return res.status(404).json({ error:'아직 안내서가 없습니다.' }); res.set({ 'Cache-Control':'no-store', 'X-Content-Type-Options':'nosniff' }); res.type('pdf').send(fs.readFileSync(p)); };
    if (req.query.kind && isAdminName(me)) return send(req.query.kind); db.get(`SELECT data FROM merchant_apps WHERE user=?`, [me], (e, a) => e || !a ? res.status(404).json({ error:'신청이 없습니다.' }) : send(_parseJson(a.data, {}).kind));
});
app.post('/api/admin/kicc-guide', (req, res) => {
    if (!requireAdmin(req, res)) return; const kind = req.body && req.body.kind, buf = Buffer.from(String((req.body && req.body.b64) || '').replace(/^data:[^,]*,/, ''), 'base64'); if (!['personal','corp'].includes(kind) || buf.subarray(0, 5).toString('latin1') !== '%PDF-' || buf.length > 15 * 1024 * 1024) return res.status(400).json({ error:'15MB 이하 PDF만 올릴 수 있습니다.' });
    try { fs.mkdirSync(KICC_SHOT_DIR, { recursive:true }); fs.writeFileSync(_guidePath(kind), buf); res.json({ success:true }); } catch (e) { res.status(500).json({ error:e.message }); }
});
// ---- KICC 회신 취합본 읽기
// 칸에서 날짜를 꺼낸다(여러 개면 마지막). 연도가 없으면 오늘에서 가장 가까운 지난 날로 본다
function _kDate(v, today){
    const s = String(v || '').trim(), ok = (y, m, d) => { const t = String(y) + String(m).padStart(2, '0') + String(d).padStart(2, '0'); return _ymdOk(t) ? t : ''; }; let m, out = '';
    if (/^\d{5}(\.\d+)?$/.test(s) && +s > 40000 && +s < 60000) return new Date(Date.UTC(1899, 11, 30 + Math.floor(+s))).toISOString().slice(0,10).replace(/-/g, '');
    if (/^20\d{6}$/.test(s)) return ok(s.slice(0,4), s.slice(4,6), s.slice(6)); if (/^\d{6}$/.test(s)) return ok('20' + s.slice(0,2), s.slice(2,4), s.slice(4));
    const re = /(?:(20\d\d|\d\d)\s*[.\-\/년]\s*)?(\d{1,2})\s*[.\-\/월]\s*(\d{1,2})(?!\d)/g; while ((m = re.exec(s))) { let d = m[1] ? ok(m[1].length === 2 ? '20' + m[1] : m[1], m[2], m[3]) : ok(today.slice(0,4), m[2], m[3]); if (d && !m[1] && d > today) d = ok(+today.slice(0,4) - 1, m[2], m[3]); if (d) out = d; }
    return out;
}
// 여부 칸: done 끝남, no 아직, bad 거절, ? 모르는 표현, '' 빈칸
function _kFlag(v, today){
    const s = String(v || '').trim(); if (!s) return { v:'' }; const date = _kDate(s, today), t = s.replace(/(?:(?:20)?\d\d\s*[.\-\/년]\s*)?\d{1,2}\s*[.\-\/월]\s*\d{1,2}\s*일?/g, '').replace(/[\s()\[\].,:]/g, '').replace(/[○◯ＯO⭕]/gi, 'O').toUpperCase();
    if (date && (!t || /^\d+$/.test(t))) return { v:'done', date, soft:1 }; if (/^(O|Y|YES|OK|V|✓|✔|완료|완료됨|완|심사완료|계약완료|전자계약완료|발급완료|발급|승인|승인완료|심사승인|통과|정상|체결|체결완료)$/.test(t)) return { v:'done', date };
    if (/^(X|N|NO|미|미완료|미완|미계약|미체결|미진행|미발급|미발송|대기|대기중|진행|진행중|심사중|심사진행|심사진행중|계약진행중|접수|접수완료|신청|신청완료|예정|-+)$/.test(t)) return { v:'no' }; if (/^(심사)?(부결|거절|반려|불가|부적합|탈락)$/.test(t)) return { v:'bad', date }; return { v:'?' };
}
function _kMid(v, num, today){
    const s = String(v || '').trim(); if (!s) return {}; const f = _kFlag(s, today); if (f.v === 'no') return {}; if (f.v === 'done' && !f.soft) return { issued:1 }; const code = /^(?=.*\d)[A-Za-z0-9_\-]{4,40}$/; let m = s.match(/MID\s*[:=]\s*([A-Za-z0-9_\-]{3,40})/i); if (m) return { mid:m[1] };
    const w = s.split(/[\s\/,|]+/).filter(Boolean); if (!w.length || w.length > 2 || !w.every(x => code.test(x))) return { odd:1 }; const warn = []; if (w.length === 2) warn.push('MID/TID 순서로 보고 앞의 번호를 골랐습니다.'); if (num && w[0].length < 8) warn.push('숫자로 적힌 번호라 맨 앞의 0이 빠졌을 수 있습니다.'); if (_kDate(w[0], today)) warn.push('날짜일 수도 있는 값입니다.'); return { mid:w[0], warn };
}
function _kiccReplyRows(buf){
    const N = (v) => String(v || '').replace(/\(.*?\)|\s/g, '').toUpperCase(), P = { review:/^심사여부|^심사결과/, contract:/^전자계약/, mid:/^MID/, sms:/^SMS발송/, resms:/^SMS재발송/, note:/^비고/, company:/^사업자명|^상호/, biz:/^사업자(등록)?번호/ }, out = []; let head = null;
    for (const s of _readXlsx(buf)) for (let i = 0, c = null; i < s.rows.length; i++) { const r = s.rows[i]; if (!r) continue;
        if (!c) { if (i > 30) break; const h = [...r].map(N), x = {}; for (const k in P) { const j = h.findIndex(v => P[k].test(v)); if (j >= 0) x[k] = j; } if (x.biz === undefined || (x.review === undefined && x.contract === undefined && x.mid === undefined)) continue; if (x.note !== undefined && x.company !== undefined && x.note > x.company) delete x.note; c = x; head = head || x; continue; }
        const raw = String(r[c.biz] || ''), biz = _digits(/^[\d.]+E\+?\d+$/i.test(raw) ? String(Math.round(+raw)) : raw.replace(/\.0+$/, '')); if (biz.length !== 10) continue; const o = { biz, line:i + 1 }; for (const k in c) if (k !== 'biz') o[k] = r[c[k]] || ''; o.midNum = !!(r.num && r.num[c.mid]); out.push(o); }
    if (!head) throw new Error('취합본에서 사업자번호와 심사·전자계약·MID 칸을 찾지 못했습니다. KICC가 보낸 취합본이 맞는지 확인해 주세요.');
    return { rows:out, lack:[['review','심사여부'],['contract','전자계약 여부'],['mid','MID/TID 발급여부'],['sms','SMS발송일자']].filter(([k]) => head[k] === undefined).map(x => x[1]) };
}
const _coName = (v) => String(v || '').replace(/주식회사|유한회사|\(주\)|㈜|\(유\)|\s/g, '').toLowerCase(), _md = (d) => d ? `${d.slice(0,4)}.${d.slice(4,6)}.${d.slice(6)}` : '';
function _kiccReplyDiff(a, r, today){
    const s = _kiccState(a, a.mid), k = s.k, d = _parseJson(a.data, {}), set = {}, ch = [], warn = [], odd = (n, v) => warn.push(`${n} 칸의 “${String(v).slice(0, 40)}”은 뜻을 알 수 없어 반영하지 않습니다.`); let mid = '', midWarn = [];
    if (r.company && _coName(r.company) !== _coName(d.company)) warn.push(`상호가 다릅니다. 취합본에는 “${String(r.company).slice(0, 40)}”로 적혀 있습니다.`);
    for (const [f, n] of [['sms','전자계약 문자'],['resms','문자 다시 보냄']]) { const v = String(r[f] || '').trim(); if (!v || ['no'].includes(_kFlag(v, today).v)) continue; const t = _kDate(v, today); if (!t) { odd(n, v); continue; } if (t > today) { warn.push(`${n} 날짜가 오늘보다 뒤입니다(${_md(t)}).`); continue; } if (a.filed_at && t < _kstYmd(a.filed_at)) { warn.push(`${n} 날짜(${_md(t)})가 접수일보다 빠릅니다. 예전 신청일 수 있어 반영하지 않습니다.`); continue; } if (t !== k[f]) { set[f] = t; ch.push([n, _md(k[f]) || '없음', _md(t)]); } }
    let f = _kFlag(r.contract, today); if (f.v === '?' || f.v === 'bad') odd('전자계약', r.contract); else if (f.v === 'done' && !k.contract) { set.contract = f.date && f.date <= today ? f.date : today; ch.push(['전자계약', '아직', '마침']); if (f.soft) warn.push('전자계약 칸에 날짜만 있어 마친 날로 읽었습니다.'); } else if (f.v === 'no' && k.contract) warn.push('이미 전자계약을 마친 것으로 되어 있는데 취합본에는 아직으로 적혀 있습니다.');
    f = _kFlag(r.review, today); const RV = { pass:'통과', reject:'거절' }, to = { done:'pass', bad:'reject' }[f.v]; if (f.v === '?') odd('심사', r.review); else if (to && to !== k.review) { set.review = to; set.review_at = f.date && f.date <= today ? f.date : today; ch.push(['카드사 심사', RV[k.review] || '진행 중', RV[to]]); if (f.soft) warn.push('심사 칸에 날짜만 있어 통과로 읽었습니다.'); } else if (f.v === 'no' && k.review) warn.push('이미 심사 결과가 있는데 취합본에는 진행 중으로 적혀 있습니다.');
    const m = _kMid(r.mid, r.midNum, today); if (m.odd) odd('MID', r.mid); if (m.issued && !k.issued) { set.issued = true; ch.push(['MID', '아직', '발급됨(번호는 취합본에 없음)']); } if (m.mid) { mid = m.mid; midWarn = m.warn || []; if (!(k.contract || set.contract)) midWarn.push('전자계약을 마쳤다는 표시가 없습니다.'); }
    const note = String(r.note || '').trim().slice(0, 300); if (note && note !== k.note) { set.note = note; ch.push(['KICC 비고', k.note || '없음', note]); }
    return { set, ch, warn, mid, midWarn };
}
const _kiccReplies = new Map();
app.post('/api/admin/kicc-reply', async (req, res) => {
    const me = requireAdmin(req, res); if (!me) return; res.set('Cache-Control', 'no-store'); const buf = Buffer.from(String((req.body && req.body.b64) || '').replace(/^data:[^,]*,/, ''), 'base64'), today = _yyyymmdd(); if (!buf.length || buf.length > 20 * 1024 * 1024) return res.status(400).json({ error:'20MB 이하 엑셀 파일을 골라 주세요.' });
    let x; try { x = _kiccReplyRows(buf); } catch (e) { return res.status(400).json({ error:/엑셀|취합본|암호|파일/.test(e.message) ? e.message : '엑셀 파일을 읽지 못했습니다. 엑셀에서 연 뒤 .xlsx로 다시 저장해 올려 주세요.' }); }
    try { const by = new Map(), ours = await _kiccBoardRows(), own = new Map(); x.rows.forEach(r => by.set(r.biz, [...(by.get(r.biz) || []), r])); ours.forEach(a => { const b = _digits(_parseJson(a.data, {}).biz_no); own.set(b, [...(own.get(b) || []), a]); });
        const items = [], hold = [], same = [], miss = [], save = {}; let used = 0;
        for (const a of ours) { const d = _parseJson(a.data, {}), b = _digits(d.biz_no), rs = by.get(b) || [], base = { user:a.user, company:d.company || a.user, biz_no:_bizFmt(b) }; if (!rs.length) { if (a.status === 'filed' && !_hasMid(a.mid)) miss.push(base); continue; } used += rs.length;
            const live = own.get(b).filter(o => o.status === 'filed'); if (_hasMid(a.mid)) { const m = _kMid(rs[rs.length - 1].mid, rs[rs.length - 1].midNum, today); if (m.mid && m.mid !== a.mid && !rs.some(r => _kMid(r.mid, r.midNum, today).mid === a.mid)) hold.push({ ...base, why:`이미 쓰는 MID(${a.mid})와 취합본의 번호(${m.mid})가 다릅니다.` }); else same.push(base); continue; }
            if (a.status !== 'filed') { hold.push({ ...base, why:'취합본에는 있지만 아직 KICC 접수로 표시하지 않은 신청입니다. 아래 [KICC 접수]에서 먼저 표시해 주세요.' }); continue; } if (live.length > 1) { hold.push({ ...base, why:'사업자번호가 같은 가맹점이 둘 이상이라 어느 곳인지 알 수 없습니다. [고치기]로 직접 입력해 주세요.' }); continue; }
            const df = rs.map(r => _kiccReplyDiff(a, r, today)); if (new Set(df.map(o => JSON.stringify([o.set, o.mid]))).size > 1) { hold.push({ ...base, why:`취합본 ${rs.map(r => r.line).join(', ')}번째 줄에 내용이 서로 다르게 적혀 있습니다. [고치기]로 직접 입력해 주세요.` }); continue; }
            const o = df[0]; if (!o.ch.length && !o.mid && !o.warn.length) { same.push(base); continue; } if (o.mid && (await _dbAll(`SELECT 1 FROM users WHERE mid=? AND name<>?`, [o.mid, a.user])).length) { o.warn.push(`MID ${o.mid}는 다른 회원이 쓰고 있어 넣지 않습니다.`); o.mid = ''; } items.push({ ...base, changes:o.ch, warn:o.warn, mid:o.mid, midWarn:o.midWarn }); save[a.user] = { set:o.set, mid:o.mid, was:a.kicc || '', filed:a.filed_at }; }
        const id = crypto.randomBytes(9).toString('hex'); for (const [k, v] of _kiccReplies) if (Date.now() - v.at > 36e5) _kiccReplies.delete(k); while (_kiccReplies.size > 4) _kiccReplies.delete(_kiccReplies.keys().next().value); _kiccReplies.set(id, { at:Date.now(), by:me, file:String((req.body && req.body.name) || '').slice(0, 120), total:x.rows.length, found:used, save });
        res.json({ id, total:x.rows.length, others:x.rows.length - used, lack:x.lack, items, hold, same:same.length, miss });
    } catch (e) { console.error('KICC 회신 읽기 오류:', e.message); res.status(500).json({ error:e.message }); }
});
app.post('/api/admin/kicc-reply-apply', async (req, res) => {
    const me = requireAdmin(req, res); if (!me) return; const b = req.body || {}, p = _kiccReplies.get(String(b.id || '')); if (!p || p.by !== me) return res.status(409).json({ error:'읽은 지 오래됐습니다. 취합본을 다시 올려 주세요.' }); _kiccReplies.delete(String(b.id)); const done = [], opened = [], fail = [];
    try { for (const c of (Array.isArray(b.picks) ? b.picks : []).slice(0, 500)) { const u = String(c.user), o = p.save[u]; if (!o || (!c.info && !c.mid)) continue; try {
            const [a] = await _dbAll(`SELECT kicc, filed_at FROM merchant_apps WHERE user=?`, [u]); if (!a || (a.kicc || '') !== o.was || a.filed_at !== o.filed) throw new Error('그사이 내용이 바뀌었습니다. 취합본을 다시 올려 주세요.');
            if (c.info && Object.keys(o.set).length) { if (!await _kiccPut(u, me, k => _kiccSet(k, o.set), { status:'reply' })) throw new Error('반영하지 못했습니다.'); } done.push(u); if (c.mid && o.mid) { await _kiccMid(u, o.mid, me); opened.push(u); } } catch (e) { fail.push({ user:u, why:e.message }); } }
        await _dbRun(`INSERT INTO settings (key,value) VALUES ('kicc_reply_last',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value`, [JSON.stringify({ at:new Date().toISOString(), by:me, file:p.file, found:p.found, applied:done.length })]); console.log('📥 KICC 회신 반영', me, done.length + '곳, MID ' + opened.length); res.json({ success:true, done, opened, fail });
    } catch (e) { res.status(500).json({ error:e.message, done, opened, fail }); }
});
// 💳 ===== [가맹점 MID 결제] 가맹점마다 KICC가 준 MID로 승인·취소·조회한다. 대금은 KICC가 가맹점에 바로 입금하므로 Admin 보관(에스크로)·정산 대상이 아니다 =====
//  스위치(settings.kicc_own)가 꺼져 있으면 모든 결제가 예전처럼 공용 MID로 나간다. 시험 결제를 통과한 MID만 열린다(시험 환경을 바꾸면 다시 시험).
async function _ownByMid(mid){
    const [a] = await _dbAll(`SELECT * FROM merchant_pay WHERE mid=?`, [mid]); if (!a) return null;
    return { user:a.user, mid:a.mid, ok_mode:a.ok_mode || '', src:a.src || '', key: a.src === 'common' ? _kiccLicenseKey() : (a.key_enc ? _openText(a.key_enc, 'mid:' + a.mid) : '') };
}
async function _ownAcct(seller){
    if (!KICC_OWN || PG_PROVIDER !== 'kicc' || !seller) return { a:null };
    const [u] = await _dbAll(`SELECT IFNULL(mid,'') mid FROM users WHERE name=?`, [seller]); if (!u || !_hasMid(u.mid)) return { a:null };   // MID가 없는 기존 상점은 공용 MID
    const a = await _ownByMid(u.mid); if (!a || a.user !== seller || a.ok_mode !== KICC_MODE) return { error:'판매자의 카드결제 준비가 아직 끝나지 않았습니다. 판매자에게 문의해 주세요.' };
    return { a };
}
async function _payAcct(p){ if (!p.own_mid) return null; const a = await _ownByMid(p.own_mid); if (!a) throw new Error('이 결제에 쓴 MID 정보가 없습니다.'); return a; }
const _payYmd = (iso) => new Date(new Date(iso || Date.now()).getTime() + 9 * 3600e3).toISOString().slice(0, 10).replace(/-/g, '');
const _payGone = (q) => !!(q && q.ok && q.found && /^(TS02|RF02)$/i.test(q.status || ''));
async function _payLook(p){ return _pgKiccInquiry({ shopTransactionId:p.moid, transactionDate:_payYmd(p.approved_at || p.created_at), acct:await _payAcct(p) }); }
async function _cancelMark(moid, ref, st, no){
    for (let i = 0; i < 6; i++) { const [p] = await _dbAll(`SELECT amount, status, cancels FROM pg_payments WHERE moid=?`, [moid]); if (!p) return; let L = _parseJson(p.cancels, []); const m = L.find(x => x.ref === ref); if (!m) return;
        if (st) { m.st = st; m.no = no || m.no || ''; m.at = new Date().toISOString(); } else L = L.filter(x => x !== m);
        const all = L.filter(x => x.st === 'done').reduce((s, x) => s + x.amount, 0) >= p.amount, now = new Date().toISOString();
        const r = await _txRun(`UPDATE pg_payments SET cancels=?, updated_at=?` + (all ? `, status='canceled', canceled_at='${now}'` : '') + ` WHERE moid=? AND IFNULL(cancels,'')=?`, [JSON.stringify(L), now, moid, p.cancels || '']); if (r.changes) return; }
    throw new Error('취소 기록을 저장하지 못했습니다.');
}
// 카드 취소: ref(주문·거래)마다 한 번만. 응답을 못 받으면 '확인 필요'로 남기고, 취소됐다고 하지 않는다
async function _payCancel(moid, ref, amount, reason){
    for (let i = 0; i < 5; i++) {
        const [p] = await _dbAll(`SELECT * FROM pg_payments WHERE moid=?`, [moid]); if (!p) return { error:'결제 기록을 찾지 못했습니다.' }; const L = _parseJson(p.cancels, []), mine = L.find(x => x.ref === ref), rest = L.filter(x => x !== mine), amt = Math.floor(Number(amount) || 0);
        if (p.status === 'canceled' || (mine && mine.st === 'done')) return { ok:true, already:true };
        if (!['approved','captured'].includes(p.status) || !p.tid) return { error:'취소할 수 있는 결제가 아닙니다. 관리자에게 문의해 주세요.' };
        if (!(amt > 0) || rest.reduce((s, x) => s + x.amount, 0) + amt > p.amount) return { error:'취소할 금액이 남은 결제 금액보다 큽니다.' };
        const full = !rest.length && amt === p.amount, sim = p.mode === 'sim'; if (!sim && p.mode !== KICC_MODE) return { error:'결제한 환경과 지금 결제 환경이 달라 취소할 수 없습니다. 관리자에게 문의해 주세요.' };
        if (mine) { if (Date.now() - new Date(mine.at) < 45000) return { error:'이미 취소를 처리하고 있습니다. 잠시 뒤 다시 확인해 주세요.', wait:true };
            const q = full ? await _payLook(p) : null; if (full && _payGone(q)) { await _cancelMark(moid, ref, 'done'); return { ok:true, already:true }; } if (!full || !q.ok || !q.found) return { error:'앞서 보낸 취소가 됐는지 KICC에서 확인해야 합니다. 관리자에게 문의해 주세요.', wait:true }; }
        const next = rest.concat({ ref, amount:amt, at:new Date().toISOString(), st:'wait' }), r = await _txRun(`UPDATE pg_payments SET cancels=?, updated_at=? WHERE moid=? AND IFNULL(cancels,'')=? AND status IN ('approved','captured')`, [JSON.stringify(next), new Date().toISOString(), moid, p.cancels || '']); if (!r.changes) continue;
        let c; if (sim) c = { ok:true, cancelPgCno:'SIMC' + Date.now() }; else { let a; try { a = await _payAcct(p); } catch (e) { await _cancelMark(moid, ref, ''); return { error:e.message }; } c = await _pgKiccCancel({ shopTransactionId:moid + 'R' + Date.now().toString(36), pgCno:p.tid, amount:full ? 0 : amt, reason, acct:a }); }
        if (c.ok) { await _cancelMark(moid, ref, 'done', c.cancelPgCno); return { ok:true }; }
        if (c.unsure) { console.error('[KICC 취소 응답 없음]', moid, c.error); return { error:'KICC에서 취소 결과를 받지 못했습니다. 관리자가 확인한 뒤 다시 시도해 주세요.', wait:true }; }
        await _cancelMark(moid, ref, ''); return { error:'카드 취소가 거절됐습니다: ' + c.error };
    }
    return { error:'다른 취소를 처리하고 있습니다. 잠시 뒤 다시 시도해 주세요.', wait:true };
}
async function _adminHas(amt){ const [a] = await _dbAll(`SELECT balance FROM users WHERE name=?`, [_adminAccount()]); return !!a && Number(a.balance) >= amt; }
// 주문 환불 전에 카드부터 취소한다. KICC로 낸 결제가 아니면(모의 결제) 그대로 지나간다
async function _refundOrderCard(ord, hold){
    if (ord.pay_method !== 'card' || !ord.pg_tid) return { ok:true }; const [p] = await _dbAll(`SELECT moid FROM pg_payments WHERE tid=? AND IFNULL(purpose,'')=''`, [ord.pg_tid]); if (!p) return { error:'결제 기록을 찾지 못해 환불할 수 없습니다. 관리자에게 문의해 주세요.' };
    if (hold > 0 && !await _adminHas(hold)) return { error:'Admin 보관 잔액이 부족하여 환불할 수 없습니다.' }; return _payCancel(p.moid, 'order' + ord.id, ord.amount, '주문 환불');
}
async function _refundTxCard(rq){
    const [t] = await _dbAll(`SELECT pg_moid, own_mid, amount, refunded FROM transactions WHERE id=?`, [rq.txId]); if (!t) return { error:'거래를 찾지 못했습니다.' }; if (t.refunded) return { error:'이미 환불 처리된 거래입니다.' }; if (!t.pg_moid) return { ok:true };
    if (!t.own_mid) { const [s] = await _dbAll(`SELECT balance FROM users WHERE name=?`, [rq.seller]); if (!s || Number(s.balance) < rq.amount) return { error:'잔액 부족으로 환불 승인 불가' }; }
    const c = await _payCancel(t.pg_moid, 'tx' + rq.txId, t.amount, '구매 환불'); return c.ok ? { ok:true, card:true, own:!!t.own_mid } : c;
}
const _refundBusy = new Set();
// 시험 결제: 승인 → 전액 취소까지 되면 그 MID를 연다
async function _ownTestDone(pay, out){
    const say = async (error) => { await _dbRun(`UPDATE merchant_pay SET test_at=?, test_err=?` + (error ? '' : `, ok_mode=?, ok_at=?, ok_by=?`) + ` WHERE mid=?`, [new Date().toISOString(), error || null, ...(error ? [] : [KICC_MODE, new Date().toISOString(), pay.buyer]), pay.own_mid]); };
    const c = await _payCancel(pay.moid, 'test', pay.amount, '시험 결제 취소'); if (!c.ok) { await say('승인은 됐지만 취소하지 못했습니다. ' + c.error); return { ok:false, error:'승인은 됐지만 취소하지 못했습니다. KICC 관리 화면에서 이 결제를 취소하고 시크릿 키를 확인해 주세요. (' + c.error + ')' }; }
    await say(''); return { ok:true, test:true, msg:'승인과 취소를 확인했습니다. 이 가맹점은 자기 MID로 결제를 받을 수 있습니다.' };
}
const _ownTestFail = (pay, error) => pay.purpose === 'test' ? _dbRun(`UPDATE merchant_pay SET test_at=?, test_err=? WHERE mid=?`, [new Date().toISOString(), String(error).slice(0, 200), pay.own_mid]).catch(() => {}) : null;
app.get('/api/admin/own-pay', async (req, res) => {
    if (!requireAdmin(req, res)) return; res.set('Cache-Control', 'no-store');
    try {
        const d = new Date(Date.now() + 9 * 3600e3), from = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), 1) - 9 * 3600e3).toISOString();
        const rows = await _dbAll(`SELECT u.name, u.mid, m.data, p.user puser, p.src, p.key_enc IS NOT NULL haskey, p.ok_mode, p.ok_at, p.test_at, p.test_err FROM users u LEFT JOIN merchant_apps m ON m.user=u.name LEFT JOIN merchant_pay p ON p.mid=u.mid WHERE IFNULL(u.mid,'') NOT IN ('','LEGACY') ORDER BY u.mid_issued_at DESC, u.name`);
        const sum = new Map(); for (const x of await _dbAll(`SELECT own_mid, amount, cancels, status FROM pg_payments WHERE own_mid IS NOT NULL AND IFNULL(purpose,'')='' AND mode=? AND approved_at>=?`, [KICC_MODE, from])) { const g = sum.get(x.own_mid) || { n:0, sum:0, back:0 }; g.n++; g.sum += x.amount; g.back += x.status === 'canceled' ? x.amount : _parseJson(x.cancels, []).filter(c => c.st === 'done').reduce((s, c) => s + c.amount, 0); sum.set(x.own_mid, g); }
        const check = await _dbAll(`SELECT p.moid, p.orderId, p.buyer, p.seller, p.amount, p.status, p.cancels, p.own_mid, p.purpose, p.created_at, o.status ost FROM pg_payments p LEFT JOIN product_orders o ON o.id=p.orderId WHERE p.provider='kicc' AND (p.status='ambiguous' OR p.cancels LIKE '%"st":"wait"%' OR (p.status='canceled' AND p.approved_at IS NOT NULL AND p.tid=o.pg_tid AND o.status<>'refunded') OR (p.status='approved' AND p.orderId IS NULL AND IFNULL(p.purpose,'')='' AND p.approved_at < ?)) ORDER BY p.id DESC LIMIT 50`, [new Date(Date.now() - 6e5).toISOString()]);
        res.json({ on:KICC_OWN, provider:PG_PROVIDER, mode:KICC_MODE, sim:_kiccIsSim(), common_key:!!_kiccLicenseKey(), month:d.getUTCMonth() + 1,
            rows:rows.map(r => ({ user:r.name, company:_parseJson(r.data, {}).company || r.name, mid:r.mid, key:r.puser !== r.name ? '' : r.src === 'common' ? 'common' : r.haskey ? 'own' : '', ok:r.puser === r.name && r.ok_mode === KICC_MODE, ok_mode:r.ok_mode || '', ok_at:r.ok_at, test_at:r.test_at, test_err:r.test_err || '', month:sum.get(r.mid) || { n:0, sum:0, back:0 } })),
            check:check.map(p => { const w = _parseJson(p.cancels, []).find(x => x.st === 'wait'); return { moid:p.moid, order:p.orderId, buyer:p.buyer, seller:p.seller, amount:w ? w.amount : p.amount, kind:p.status === 'ambiguous' ? 'pay' : w ? 'cancel' : p.status === 'approved' ? 'left' : 'gone', busy:!!(w && Date.now() - new Date(w.at) < 45000), test:p.purpose === 'test', mid:p.own_mid || '', at:p.created_at }; }) });
    } catch (e) { res.status(500).json({ error:e.message }); }
});
app.post('/api/admin/own-pay', async (req, res) => {
    const me = requireAdmin(req, res); if (!me) return; const on = req.body && req.body.on === true;
    try { await _dbRun(`INSERT INTO settings (key,value) VALUES ('kicc_own',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value`, [on ? '1' : '0']); KICC_OWN = on; console.log('💳 가맹점 MID 결제', on ? '켬' : '끔', me); res.json({ success:true, on }); } catch (e) { res.status(500).json({ error:e.message }); }
});
app.post('/api/admin/own-pay/key', async (req, res) => {
    const me = requireAdmin(req, res); if (!me) return; if (!_rrnConnOk(req)) return res.status(400).json({ error:'시크릿 키는 https 주소로 접속했을 때만 저장할 수 있습니다.' });
    const b = req.body || {}, user = String(b.user || ''), common = b.common === true, key = String(b.key || '').trim(); if (!common && !/^[\x21-\x7e]{8,200}$/.test(key)) return res.status(400).json({ error:'시크릿 키를 확인해 주세요. 빈칸 없이 8자 이상입니다.' }); if (common && !_kiccLicenseKey() && !_kiccIsSim()) return res.status(400).json({ error:'서버에 공용 시크릿 키가 없습니다.' });
    try { const [u] = await _dbAll(`SELECT IFNULL(mid,'') mid FROM users WHERE name=?`, [user]); if (!u || !_hasMid(u.mid)) return res.status(404).json({ error:'MID를 먼저 등록해 주세요.' });
        await _dbRun(`INSERT INTO merchant_pay (mid,user,src,key_enc,updated_at,updated_by) VALUES (?,?,?,?,?,?) ON CONFLICT(mid) DO UPDATE SET user=excluded.user, src=excluded.src, key_enc=excluded.key_enc, updated_at=excluded.updated_at, updated_by=excluded.updated_by, ok_mode=NULL, ok_at=NULL, ok_by=NULL, test_at=NULL, test_err=NULL`, [u.mid, user, common ? 'common' : 'own', common ? null : _sealText(key, 'mid:' + u.mid), new Date().toISOString(), me]); res.json({ success:true });
    } catch (e) { res.status(500).json({ error:e.message }); }
});
// 결과를 모르는 결제: 먼저 KICC에 조회하고, 조회로 알 수 없을 때만 관리자가 KICC 화면에서 본 대로 정한다
app.post('/api/admin/own-pay/check', async (req, res) => {
    const me = requireAdmin(req, res); if (!me) return; const { moid, act } = req.body || {};
    try { const [p] = await _dbAll(`SELECT * FROM pg_payments WHERE moid=?`, [String(moid || '')]); if (!p) return res.status(404).json({ error:'결제 기록이 없습니다.' }); const w = _parseJson(p.cancels, []).find(x => x.st === 'wait'); if (act === 'cancel' && p.status === 'approved' && !p.orderId && !p.purpose && !w) { const c = await _payCancel(p.moid, 'left', p.amount, '구매 기록 없는 결제 취소'); return c.ok ? res.json({ success:true, msg:'결제를 취소했습니다.' }) : res.status(502).json({ error:c.error }); }
        if (p.status !== 'ambiguous' && !w) return res.json({ success:true, msg:'이미 확인된 결제입니다.' }); if (w && Date.now() - new Date(w.at) < 45000) return res.status(409).json({ error:'지금 처리하는 중입니다. 1분 뒤 다시 눌러 주세요.' });
        const now = new Date().toISOString();
        if (act === 'done' || act === 'undo') { console.log('💳 관리자 확인', moid, act, me); if (w) { await _cancelMark(p.moid, w.ref, act === 'done' ? 'done' : ''); return res.json({ success:true, msg:act === 'done' ? '취소된 것으로 기록했습니다. 판매자가 환불을 다시 누르면 주문이 마무리됩니다.' : '취소되지 않은 것으로 기록했습니다. 환불을 다시 시도할 수 있습니다.' }); }
            await _dbRun(`UPDATE pg_payments SET status=?, updated_at=?, fail_reason=? WHERE moid=? AND status='ambiguous'`, [act === 'done' ? 'canceled' : 'error', now, '관리자 확인: ' + (act === 'done' ? '취소됨' : '결제 안 됨'), p.moid]); return res.json({ success:true, msg:'기록했습니다.' }); }
        const q = await _payLook(p); if (!q.ok) return res.json({ success:true, unknown:true, msg:'KICC에서 조회하지 못했습니다. KICC 관리 화면에서 확인한 뒤 아래에서 골라 주세요.' + (/[가-힣]/.test(q.error || '') ? ' (' + q.error + ')' : '') });
        if (_payGone(q)) { if (w && w.amount === p.amount) await _cancelMark(p.moid, w.ref, 'done'); else if (!w) await _dbRun(`UPDATE pg_payments SET status='canceled', canceled_at=?, updated_at=? WHERE moid=?`, [now, now, p.moid]); else return res.json({ success:true, unknown:true, msg:'일부 취소라 조회만으로 알 수 없습니다. KICC 관리 화면에서 확인해 주세요.' }); return res.json({ success:true, msg:'KICC에서 취소된 것을 확인했습니다.' + (w && p.orderId ? ' 판매자가 환불을 다시 누르면 주문이 마무리됩니다.' : '') }); }
        if (w) return res.json({ success:true, unknown:true, msg:'KICC에 취소 기록이 보이지 않습니다. KICC 관리 화면에서 한 번 더 확인해 주세요.' });
        if (!q.found) return res.json({ success:true, unknown:true, msg:'KICC에서 이 결제를 찾지 못했습니다. KICC 관리 화면에서 한 번 더 확인해 주세요.' });
        await _dbRun(`UPDATE pg_payments SET status='approved', tid=?, approved_at=COALESCE(approved_at,?), updated_at=? WHERE moid=? AND status='ambiguous'`, [q.pgCno, now, now, p.moid]); const c = await _payCancel(p.moid, 'amb', p.amount, '결과 불명 결제 취소'); return c.ok ? res.json({ success:true, msg:'KICC에 결제가 남아 있어 취소했습니다.' }) : res.status(502).json({ error:c.error });
    } catch (e) { res.status(500).json({ error:e.message }); }
});
// 💳 판매자(가맹점) MID 게이트 — 규제업종 판매자가 MID 미발급이면 결제 차단 메시지 반환(없으면 null)
function _requireSellerMid(seller, cb){
    if (!seller) return cb(null);
    db.get(`SELECT business_type, IFNULL(mid,'') mid FROM users WHERE name=?`, [seller], (e, s) => {
        if (e || !s) return cb(null);
        if (KICC_REG_TYPES.includes(s.business_type) && !s.mid) return cb('판매자(가맹점)의 KICC 심사·MID 발급이 아직 완료되지 않아 결제할 수 없습니다. 가맹점 승인 후 다시 시도해 주세요.');
        _ownAcct(seller).then(w => cb(w.error || null), () => cb('판매자의 결제 정보를 확인하지 못했습니다. 잠시 뒤 다시 시도해 주세요.'));
    });
}

app.post('/api/user/update', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    // 🔐 본인 계정만 수정 가능(예전: 무인증 → 타인 계정 탈취 가능)
    if (req.body.name && req.body.name !== me) return res.status(403).json({ error: '본인 계정만 수정할 수 있습니다.' });
    const target = me;
    // 비밀번호는 새로 입력했을 때만 변경(빈 값이면 유지) + 해시 저장
    const pw = req.body.password;
    // 🧾 세금계산서용 사업자 정보 — 값이 오면 갱신, 없으면(undefined) 기존 유지(COALESCE)
    const bz = req.body, hasBz = (k) => (bz[k] !== undefined ? (k==='biz_no' ? _digits(bz[k]) : String(bz[k])) : null);
    const bizSet = `, biz_no = COALESCE(?, biz_no), biz_company = COALESCE(?, biz_company), biz_ceo = COALESCE(?, biz_ceo), biz_addr = COALESCE(?, biz_addr), biz_industry = COALESCE(?, biz_industry), biz_item = COALESCE(?, biz_item), tax_email = COALESCE(?, tax_email)`;
    const bizVals = [hasBz('biz_no'), hasBz('biz_company'), hasBz('biz_ceo'), hasBz('biz_addr'), hasBz('biz_industry'), hasBz('biz_item'), hasBz('tax_email')];
    if (pw && String(pw).length > 0) {
        db.run(`UPDATE users SET password = ?, realname = ?, bank = ?, account = ?, profilePic = ?, phone = ?, email = ?, shipping_address = ?${bizSet} WHERE name = ?`,
            [hashPassword(pw), req.body.realname, req.body.bank, req.body.account, req.body.profilePic, req.body.phone || '', req.body.email || '', req.body.shipping_address || '', ...bizVals, target],
            () => res.json({ success: true }));
    } else {
        db.run(`UPDATE users SET realname = ?, bank = ?, account = ?, profilePic = ?, phone = ?, email = ?, shipping_address = ?${bizSet} WHERE name = ?`,
            [req.body.realname, req.body.bank, req.body.account, req.body.profilePic, req.body.phone || '', req.body.email || '', req.body.shipping_address || '', ...bizVals, target],
            () => res.json({ success: true }));
    }
});

// 🚀 비밀번호 변경 후 force_pwd_change 플래그 해제
app.post('/api/user/change-password', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const { name, newPassword } = req.body;
    if (name && name !== me) return res.status(403).json({ error: '본인 계정만 변경할 수 있습니다.' });
    if(!newPassword || newPassword.length < 4) return res.status(400).json({ error: "비밀번호는 4자 이상이어야 합니다." });
    db.run(`UPDATE users SET password = ?, force_pwd_change = 0, reset_otp = NULL, reset_otp_expiry = NULL, reset_otp_used = 0 WHERE name = ?`,
        [hashPassword(newPassword), me], (err) => {
            if(err) return res.status(500).json({ error: err.message });
            res.json({ success: true });
        });
});

// 🚀 회원 검색 (이름/실명/전화로 부분 매칭) - 친구 등록용
app.get('/api/users/search', (req, res) => {
    const q = (req.query.q || '').trim(); const exclude = req.query.exclude || '';
    if(!q || q.length < 1) return res.json([]);
    const like = `%${q}%`;
    db.all(`SELECT name, profilePic, phone, realname FROM users WHERE (name LIKE ? OR realname LIKE ? OR phone LIKE ?) AND name != ? LIMIT 20`,
        [like, like, like, exclude], (err, rows) => res.json(rows || []));
});
// 🚀 전체 사용자 정보 (잔액 + 프로필 + 전화 + 이메일 + 주소)
//  🔐 준(semi)공개: 이름/프로필/실명은 누구나(공개 표시용), PII(전화/이메일/주소/사업자/세금이메일)는 본인·관리자만.
app.get('/api/users/:name', (req, res) => {
    const caller = authUser(req);   // 무인증 허용(공개 표시용) — 필드 게이팅으로 PII 보호
    const target = req.params.name;
    db.get(`SELECT name, balance, profilePic, phone, email, shipping_address, realname, business_type, biz_no, biz_company, biz_ceo, biz_addr, biz_industry, biz_item, tax_email FROM users WHERE name = ?`, [target], (err, row) => {
        if (err) return res.status(500).json({ error: err.message });
        if (!row) return res.json({ balance: 0 });
        const isOwner = !!caller && (caller === target || isAdminName(caller));
        if (!isOwner) {
            ['phone', 'email', 'shipping_address', 'biz_no', 'biz_company', 'biz_ceo', 'biz_addr', 'biz_industry', 'biz_item', 'tax_email'].forEach(k => { delete row[k]; });
        }
        res.json(row);
    });
});

// 🚀 ============ 아이디 찾기 ============
// 가입 시 등록한 이메일(또는 휴대전화)로 아이디(들) 조회. 무차별 조회 방지 rate-limit.
app.post('/api/auth/find-id', (req, res) => {
    if (rateLimitHit(req, res, 'find-id', 8)) return;
    rateLimitFail(req, 'find-id');
    const email = String((req.body && req.body.email) || '').trim().toLowerCase();
    const phoneRaw = String((req.body && req.body.phone) || '').replace(/[^0-9]/g, '');
    if (!email && !phoneRaw) return res.status(400).json({ error: '가입 시 등록한 이메일 또는 휴대전화번호를 입력해 주세요.' });
    const q = email
        ? `SELECT name FROM users WHERE lower(email) = ?`
        : `SELECT name FROM users WHERE replace(replace(replace(phone,'-',''),' ',''),'+','') = ?`;
    db.all(q, [email || phoneRaw], (err, rows) => {
        if (err) return res.status(500).json({ error: err.message });
        if (!rows || !rows.length) return res.status(404).json({ error: '입력하신 정보로 가입된 아이디를 찾을 수 없습니다.' });
        res.json({ ids: rows.map(r => r.name), count: rows.length });
    });
});

// 🚀 ============ 비밀번호 찾기 (OTP 흐름) ============
// Step 1: ID로 가입된 이메일 조회 (마스킹된 형태 반환)
app.post('/api/auth/find-email', (req, res) => {
    const { name } = req.body;
    db.get(`SELECT email FROM users WHERE name = ?`, [name], (err, row) => {
        if(!row) return res.status(404).json({ error: "해당 ID로 가입된 회원이 없습니다." });
        if(!row.email) return res.status(400).json({ error: "등록된 이메일이 없습니다. 관리자(Admin)에게 비밀번호 복구를 요청해 주세요." });
        // 이메일 마스킹: a***@domain.com
        const masked = row.email.replace(/^(.{1,2})(.*)(@.*)$/, (m, p1, p2, p3) => p1 + '*'.repeat(Math.max(p2.length, 3)) + p3);
        res.json({ name, maskedEmail: masked });
    });
});

// Step 2: OTP 생성 및 (이메일 발송 시뮬레이션) - 데모 환경이므로 응답에 OTP 동봉
app.post('/api/auth/send-otp', (req, res) => {
    if (rateLimitHit(req, res, 'send-otp', 5)) return;   // 🔐 OTP 발송 남용 방지(5회)
    rateLimitFail(req, 'send-otp');   // 발송 자체를 1회로 카운트(성공/실패 무관 — 스팸 발송 제한)
    const { name } = req.body;
    db.get(`SELECT email FROM users WHERE name = ?`, [name], (err, row) => {
        if(!row || !row.email) return res.status(404).json({ error: "사용자 또는 이메일 정보가 없습니다." });
        const otp = crypto.randomInt(100000, 1000000).toString();   // 예측 어려운 난수 OTP
        const expiry = Date.now() + 10 * 60 * 1000; // 10분
        db.run(`UPDATE users SET reset_otp = ?, reset_otp_expiry = ?, reset_otp_used = 0 WHERE name = ?`,
            [otp, expiry, name], (e2) => {
                if(e2) return res.status(500).json({ error: e2.message });
                console.log(`[OTP 발송] ${name} (${row.email}) → ${otp}  (10분 유효)`);
                // 🔐 OTP를 응답에 노출하지 않음(예전 demo_otp = 계정 탈취 취약점). 서버 콘솔/이메일로만 전달.
                //   이메일 발송(SES/sendgrid 등) 미구성 시 자가복구 대신 Admin이 reset-password로 복구.
                res.json({ success: true, email: row.email, otp_sent: true, expires_in_minutes: 10 });
            });
    });
});

// Step 3: OTP로 로그인 → 1회용 토큰 검증 + force_pwd_change 플래그 ON
app.post('/api/auth/login-with-otp', (req, res) => {
    if (rateLimitHit(req, res, 'otp-login', 5)) return;   // 🔐 OTP 무차별 대입 방지(5회)
    const { name, otp } = req.body;
    db.get(`SELECT * FROM users WHERE name = ?`, [name], (err, row) => {
        if(!row) { rateLimitFail(req, 'otp-login'); return res.status(404).json({ error: "ID를 찾을 수 없습니다." }); }
        if(!row.reset_otp) return res.status(400).json({ error: "발급된 OTP가 없습니다. 먼저 OTP를 요청해 주세요." });
        if(row.reset_otp_used) return res.status(400).json({ error: "이미 사용된 OTP입니다." });
        if(Date.now() > Number(row.reset_otp_expiry || 0)) return res.status(400).json({ error: "OTP가 만료되었습니다. 다시 요청해 주세요." });
        if(row.reset_otp !== String(otp).trim()) { rateLimitFail(req, 'otp-login'); return res.status(401).json({ error: "OTP가 일치하지 않습니다." }); }
        rateLimitReset(req, 'otp-login');
        // OTP 사용 처리 + 비밀번호 강제 변경 플래그 설정
        db.run(`UPDATE users SET reset_otp_used = 1, force_pwd_change = 1 WHERE name = ?`, [name], (e2) => {
            row.force_pwd_change = 1;
            { const _tk2 = issueToken(row.name); _enforceSingleSession(row.name, _tk2); res.json({ success: true, user: Object.assign(stripPwd(row), { isAdmin: isAdminName(row.name) }), token: _tk2, mustChangePassword: true, isAdmin: isAdminName(row.name) }); }
        });
    });
});

// 🚀 Admin 전용: 모든 회원 정보 조회 (복구 목적)
app.post('/api/admin/all-users', (req, res) => {
    if(!requireAdmin(req,res)) return;
    // 🔐 비밀번호(해시)는 반환하지 않음 — 평문 덤프 취약점 제거. 복구는 admin/reset-password 사용.
    db.all(`SELECT name, realname, bank, account, phone, email, shipping_address, balance, business_type, license_no,
            CASE WHEN password LIKE 'scrypt$%' THEN '해시' ELSE '평문(미로그인)' END as pwState,
            CASE WHEN profilePic IS NOT NULL AND profilePic != '' THEN '있음' ELSE '없음' END as hasPic
            FROM users ORDER BY name`, [], (err, rows) => {
        if(err) return res.status(500).json({ error: err.message });
        res.json(rows || []);
    });
});

// 🗂 오픈 카테고리 조회(공개) — 가입 업체유형·상점 카테고리 select 필터에 사용
app.get('/api/settings/open-categories', (req, res) => {
    db.get(`SELECT value FROM settings WHERE key='open_categories'`, [], (e, row) => {
        const v = (row && row.value) || 'dental_clinic,dental_lab';
        res.json({ categories: String(v).split(',').map(s => s.trim()).filter(Boolean) });
    });
});
// 🗂 Admin: 오픈 카테고리 설정(어떤 업체유형/카테고리를 노출할지)
app.post('/api/admin/open-categories', (req, res) => {
    if(!requireAdmin(req,res)) return;
    let cats = Array.isArray(req.body.categories) ? req.body.categories : [];
    const ALLOWED = ['individual','general','food','dental_lab','dental_clinic','medical','pharmacy','medical_wholesale','fashion','beauty','education','art','music','game','craft','construction','real_estate','auto','pet','sports','book','legal','finance','other'];
    cats = cats.map(c => String(c||'').trim()).filter(c => ALLOWED.includes(c));
    if(!cats.length) cats = ['dental_clinic','dental_lab'];   // 최소 보장(빈 목록 방지)
    db.run(`INSERT INTO settings (key, value) VALUES ('open_categories', ?) ON CONFLICT(key) DO UPDATE SET value=?`, [cats.join(','), cats.join(',')], (e) => {
        if(e) return res.status(500).json({ error: e.message });
        res.json({ ok: true, categories: cats });
    });
});
// ☁️ 클라우드(파일검색 데이터의 클라우드 복사) 전역 활성화 설정 — 관리자가 켜야 파일검색에 '클라우드' 버튼 노출.
app.get('/api/settings/cloud-mirror', (req, res) => {
    db.get(`SELECT value FROM settings WHERE key='cloud_mirror_enabled'`, [], (e, row) => {
        res.json({ enabled: String((row && row.value) || '0').trim() === '1' });
    });
});
app.post('/api/admin/cloud-mirror', (req, res) => {
    if(!requireAdmin(req,res)) return;
    const on = (req.body && (req.body.enabled === true || String(req.body.enabled) === '1' || String(req.body.enabled) === 'true')) ? '1' : '0';
    db.run(`INSERT INTO settings (key, value) VALUES ('cloud_mirror_enabled', ?) ON CONFLICT(key) DO UPDATE SET value=?`, [on, on], (e) => {
        if(e) return res.status(500).json({ error: e.message });
        res.json({ ok: true, enabled: on === '1' });
    });
});

// 📢 공지·광고 배너 — 상단 중앙 배너 내용/색상. 모든 사용자에게 노출(공개 조회), 관리자만 수정.
app.get('/api/settings/notice-banner', (req, res) => {
    db.get(`SELECT value FROM settings WHERE key='notice_banner'`, [], (e, row) => {
        let cfg = {};
        try { cfg = JSON.parse((row && row.value) || '{}') || {}; } catch(_) { cfg = {}; }
        res.json(cfg);
    });
});
app.post('/api/admin/notice-banner', (req, res) => {
    if(!requireAdmin(req,res)) return;
    const b = req.body || {};
    // 저장 필드만 화이트리스트 — 텍스트/배경/글자색/배경색 기준값
    const cfg = {
        text: String(b.text || '').slice(0, 500),
        bg: String(b.bg || '').slice(0, 200),
        bgColor: String(b.bgColor || '').slice(0, 40),
        color: String(b.color || '').slice(0, 40),
        updatedAt: Date.now()
    };
    const v = JSON.stringify(cfg);
    db.run(`INSERT INTO settings (key, value) VALUES ('notice_banner', ?) ON CONFLICT(key) DO UPDATE SET value=?`, [v, v], (e) => {
        if(e) return res.status(500).json({ error: e.message });
        res.json({ ok: true, ...cfg });
    });
});

// 🏥 Admin: 회원 업종(business_type) 변경 — 잘못 가입된 업종 정정(예: 치과인데 일반 병·의원으로 가입 → 치과 병·의원)
app.post('/api/admin/user-business-type', (req, res) => {
    if(!requireAdmin(req,res)) return;
    const name = String(req.body.name || '').trim();
    const bt = String(req.body.business_type || '').trim();
    const ALLOWED = ['individual','general','food','dental_lab','dental_clinic','medical','pharmacy','medical_wholesale','fashion','beauty','education','art','music','game','craft','construction','real_estate','auto','pet','sports','book','legal','finance','other'];
    if(!name || !ALLOWED.includes(bt)) return res.status(400).json({ error: '잘못된 요청(이름/업종 확인).' });
    db.run(`UPDATE users SET business_type = ? WHERE name = ?`, [bt, name], function(e){
        if(e) return res.status(500).json({ error: e.message });
        if(this.changes === 0) return res.status(404).json({ error: '회원을 찾을 수 없습니다.' });
        res.json({ ok: true, name, business_type: bt });
    });
});

// 🚀 Admin 전용: 특정 회원 비밀번호 강제 재설정 (복구 목적)
app.post('/api/admin/reset-password', (req, res) => {
    if(!requireAdmin(req,res)) return;
    const { targetName, newPassword } = req.body;
    if(!targetName || !newPassword) return res.status(400).json({ error: "필수 필드 누락" });
    db.run(`UPDATE users SET password = ?, force_pwd_change = 0, reset_otp = NULL, reset_otp_expiry = NULL, reset_otp_used = 0 WHERE name = ?`,
        [hashPassword(newPassword), targetName], function(err) {
            if(err) return res.status(500).json({ error: err.message });
            if(this.changes === 0) return res.status(404).json({ error: "회원을 찾을 수 없습니다." });
            res.json({ success: true });
        });
});

// 🏥 상점의 '거래처' 정보와 일치하는 가입 회원을 찾아 자동으로 친구로 등록한다.
//    잘못 엮이면 모르는 사람이 친구가 되므로, 확실한 단서(연락처·이메일)나
//    '이름 + 주소'가 함께 맞을 때만 인정한다.
function _digits(v) { return String(v || '').replace(/[^0-9]/g, ''); }
function _normTxt(v) { return String(v || '').replace(/[\s\-().,]/g, '').toLowerCase(); }
function _autoFriendFromClinics(owner, clinics, cb) {
    cb = cb || function () {};
    if (!owner || !Array.isArray(clinics) || !clinics.length) return cb(null, []);
    db.all(`SELECT name, realname, phone, email, shipping_address FROM users`, [], (e, users) => {
        if (e || !users) return cb(e, []);
        db.all(`SELECT owner, name FROM stores`, [], (e2, stores) => {
            const storeNames = {};   // 회원 → 그 회원이 운영하는 상점 이름들
            (stores || []).forEach(st => { if (!st.owner) return; (storeNames[st.owner] = storeNames[st.owner] || []).push(_normTxt(st.name)); });
            const matched = [];
            clinics.forEach(c => {
                const cPhone = _digits(c && c.phone), cEmail = String((c && c.email) || '').trim().toLowerCase();
                const cName = _normTxt(c && c.name), cAddr = _normTxt(c && c.addr), cCeo = _normTxt(c && c.ceo);
                for (const u of users) {
                    if (!u.name || u.name === owner) continue;
                    let hit = '';
                    // 1) 연락처 일치 — 가장 확실
                    if (!hit && cPhone.length >= 9 && _digits(u.phone) === cPhone) hit = 'phone';
                    // 2) 이메일 일치
                    if (!hit && cEmail && String(u.email || '').trim().toLowerCase() === cEmail) hit = 'email';
                    // 3) 이름(상점명 또는 실명) + 주소가 함께 일치
                    if (!hit && cName && cAddr) {
                        const names = (storeNames[u.name] || []).concat([_normTxt(u.realname), _normTxt(u.name)]).filter(Boolean);
                        const uAddr = _normTxt(u.shipping_address);
                        const nameHit = names.some(n => n && (n === cName || (n.length >= 4 && cName.indexOf(n) >= 0) || (cName.length >= 4 && n.indexOf(cName) >= 0)));
                        const addrHit = uAddr && cAddr && (uAddr.indexOf(cAddr.slice(0, 10)) >= 0 || cAddr.indexOf(uAddr.slice(0, 10)) >= 0);
                        if (nameHit && addrHit) hit = 'name+addr';
                    }
                    // 4) 대표자명 + 연락처 뒷자리처럼 애매한 조합은 일부러 제외(오인 방지)
                    if (hit) { matched.push({ user: u.name, by: hit, clinic: (c && c.name) || '' }); break; }
                }
            });
            if (!matched.length) return cb(null, []);
            let done = 0;
            matched.forEach(m => {
                _linkFriends(owner, m.user, () => { if (++done === matched.length) cb(null, matched); });
            });
            console.log('🤝 거래처 자동 친구:', owner, '→', matched.map(m => m.user + '(' + m.by + ')').join(', '));
        });
    });
}

// 🤝 실제로 친구를 맺는 공통 처리 — 주문·초대처럼 '이미 관계가 성립된' 흐름과 요청 수락이 함께 쓴다.
function _linkFriends(a, b, cb) {
    db.get(`SELECT name, profilePic FROM users WHERE name = ?`, [a], (e1, ra) => {
        db.get(`SELECT name, profilePic FROM users WHERE name = ?`, [b], (e2, rb) => {
            if (!ra || !rb) return cb(new Error('미존재 회원 식별자'));
            db.run(`INSERT OR IGNORE INTO friends (userName, friendName) VALUES (?, ?)`, [a, b], () => {
                db.run(`INSERT OR IGNORE INTO friends (userName, friendName) VALUES (?, ?)`, [b, a], () => {
                    db.run(`DELETE FROM friend_requests WHERE (fromName=? AND toName=?) OR (fromName=? AND toName=?)`, [a, b, b, a], () => {
                        try { io.emit('friend_added', { a: a, b: b, aPic: (ra && ra.profilePic) || null, bPic: (rb && rb.profilePic) || null }); } catch (_) {}
                        cb(null, { me: ra, partner: rb });
                    });
                });
            });
        });
    });
}
// 🤝 친구 신청 — 바로 등록하지 않고 상대의 수락을 기다린다.
app.post('/api/friend/request', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const to = String((req.body && req.body.friendName) || '').trim();
    if (!to) return res.status(400).json({ error: '상대 ID가 필요합니다.' });
    if (to === me) return res.status(400).json({ error: '본인 ID는 추가할 수 없습니다.' });
    db.get(`SELECT name, profilePic FROM users WHERE name = ?`, [to], (e, row) => {
        if (!row) return res.status(404).json({ error: '미존재 회원 식별자' });
        db.get(`SELECT 1 AS ok FROM friends WHERE userName=? AND friendName=?`, [me, to], (e2, fr) => {
            if (fr) return res.status(400).json({ error: '이미 친구입니다.', already: true });
            // 상대가 이미 나에게 신청해 둔 상태면 → 서로 원한 것이므로 바로 성립시킨다.
            db.get(`SELECT 1 AS ok FROM friend_requests WHERE fromName=? AND toName=?`, [to, me], (e3, rev) => {
                if (rev) {
                    return _linkFriends(me, to, (err, r) => {
                        if (err) return res.status(500).json({ error: err.message });
                        res.json({ success: true, accepted: true, partner: r.partner });
                    });
                }
                db.run(`INSERT OR IGNORE INTO friend_requests (fromName, toName, createdAt) VALUES (?,?,?)`, [me, to, Date.now()], (ie) => {
                    if (ie) return res.status(500).json({ error: ie.message });
                    try { io.to(to).emit('friend_request', { from: me }); io.emit('friend_request_changed', { a: me, b: to }); } catch (_) {}
                    try { sendPushToUser(to, { title: '친구 신청', body: me + ' 님이 친구를 신청했습니다.', url: '/' }); } catch (_) {}
                    res.json({ success: true, requested: true });
                });
            });
        });
    });
});
// 받은/보낸 신청 목록
app.get('/api/friend/requests', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    db.all(`SELECT r.fromName AS name, r.createdAt, u.profilePic, u.realname FROM friend_requests r LEFT JOIN users u ON u.name = r.fromName WHERE r.toName = ? ORDER BY r.createdAt DESC`, [me], (e, incoming) => {
        db.all(`SELECT r.toName AS name, r.createdAt, u.profilePic, u.realname FROM friend_requests r LEFT JOIN users u ON u.name = r.toName WHERE r.fromName = ? ORDER BY r.createdAt DESC`, [me], (e2, outgoing) => {
            res.json({ incoming: incoming || [], outgoing: outgoing || [] });
        });
    });
});
// 수락 → 친구 성립
app.post('/api/friend/accept', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const from = String((req.body && req.body.fromName) || '').trim();
    if (!from) return res.status(400).json({ error: '신청자 ID가 필요합니다.' });
    db.get(`SELECT 1 AS ok FROM friend_requests WHERE fromName=? AND toName=?`, [from, me], (e, row) => {
        if (!row) return res.status(404).json({ error: '해당 친구 신청이 없습니다.' });
        _linkFriends(me, from, (err, r) => {
            if (err) return res.status(500).json({ error: err.message });
            try { sendPushToUser(from, { title: '친구 수락', body: me + ' 님이 친구 신청을 수락했습니다.', url: '/' }); } catch (_) {}
            res.json({ success: true, partner: r.partner });
        });
    });
});
// 거절(받은 것) / 취소(보낸 것)
app.post('/api/friend/reject', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const from = String((req.body && req.body.fromName) || '').trim();
    db.run(`DELETE FROM friend_requests WHERE fromName=? AND toName=?`, [from, me], function (e) {
        if (e) return res.status(500).json({ error: e.message });
        try { io.emit('friend_request_changed', { a: from, b: me }); } catch (_) {}
        res.json({ success: true, removed: this.changes });
    });
});
app.post('/api/friend/cancel', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const to = String((req.body && req.body.toName) || '').trim();
    db.run(`DELETE FROM friend_requests WHERE fromName=? AND toName=?`, [me, to], function (e) {
        if (e) return res.status(500).json({ error: e.message });
        try { io.emit('friend_request_changed', { a: me, b: to }); } catch (_) {}
        res.json({ success: true, removed: this.changes });
    });
});

// ⚠️ 아래 /api/friend/add 는 '이미 관계가 성립된' 자동 흐름 전용이다
//    (주문 개설, 초대 수락, 상점 문의 등 — 대화방을 열려면 양측이 친구여야 한다).
//    사용자가 직접 누르는 친구 추가는 위의 /api/friend/request 를 쓴다.
app.post('/api/friend/add', (req, res) => {
    const userName = requireUser(req, res); if (!userName) return;   // 🔐 신원=토큰(본문 userName 무시)
    const { friendName } = req.body;
    if(userName === friendName) return res.status(400).json({ error: "본인 ID는 추가할 수 없습니다." });
    db.get(`SELECT name, profilePic FROM users WHERE name = ?`, [friendName], (err, row) => {
        if(!row) return res.status(404).json({ error: "미존재 회원 식별자" });
        db.get(`SELECT name, profilePic FROM users WHERE name = ?`, [userName], (e2, meRow) => {
            db.run(`INSERT OR IGNORE INTO friends (userName, friendName) VALUES (?, ?)`, [userName, friendName], () => {
                db.run(`INSERT OR IGNORE INTO friends (userName, friendName) VALUES (?, ?)`, [friendName, userName], () => {
                    // 🚀 socket으로 양측에 친구 추가 사실 즉시 알림 → 별도 새로고침 없이 친구목록/대화방 갱신
                    try {
                        io.emit('friend_added', { a: userName, b: friendName, aPic: meRow && meRow.profilePic || null, bPic: row.profilePic || null });
                    } catch(e) {}
                    res.json({ success: true, partner: row });
                });
            });
        });
    });
});
app.get('/api/friends/:userName', (req, res) => {
    if (!requireSelfOrAdmin(req, res, req.params.userName)) return;   // 🔐 본인 친구목록만
    db.all(`SELECT u.name, u.profilePic FROM friends f JOIN users u ON f.friendName = u.name WHERE f.userName = ?`, [req.params.userName], (err, rows) => res.json(rows || []));
});

// 🟢 현재 온라인(접속 중) 사용자 목록 — 친구 목록 로그인 상태 표시용
app.get('/api/online', (req, res) => { res.json({ users: Array.from(ONLINE.keys()) }); });

// 🧑‍🤝‍🧑 친구 삭제(양방향). 대화(chats)는 유지 → 재등록 시 이어짐.
app.post('/api/friend/remove', (req, res) => {
    const userName = requireUser(req, res); if (!userName) return;   // 🔐 신원=토큰
    const { friendName } = req.body;
    if (!friendName) return res.status(400).json({ error: '삭제 대상이 없습니다.' });
    db.run(`DELETE FROM friends WHERE (userName=? AND friendName=?) OR (userName=? AND friendName=?)`, [userName, friendName, friendName, userName], function(e) {
        if (e) return res.status(500).json({ error: e.message });
        res.json({ success: true });
    });
});

// 🔔 방별 정확한 미읽음 개수 — 클라이언트가 보유한 방별 읽음 id(reads)를 받아, 그 이후 상대/시스템 외 메시지 수를 반환
app.post('/api/chat/unread-counts', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const reads = (req.body && req.body.reads) || {};
    const roomIds = Object.keys(reads);
    if (!roomIds.length) return res.json({});
    // 🗑 내가 퇴장(숨김)한 방은 미읽음 0 (유령 배지 방지)
    db.all(`SELECT roomId FROM chat_hidden WHERE user = ?`, [me], (eh, hrows) => {
        const hidden = new Set((hrows || []).map(r => r.roomId));
        const out = {}; let pending = roomIds.length;
        roomIds.forEach(rid => {
            if (hidden.has(rid)) { out[rid] = 0; if (--pending === 0) res.json(out); return; }
            const readId = Number(reads[rid]) || 0;
            db.get(`SELECT COUNT(*) AS c FROM chats WHERE roomId = ? AND id > ? AND sender != ? AND sender != '__system__'`, [rid, readId, me], (e, row) => {
                out[rid] = (row && row.c) || 0;
                if (--pending === 0) res.json(out);
            });
        });
    });
});

app.get('/api/chat/active-rooms/:name', (req, res) => {
    if (!requireSelfOrAdmin(req, res, req.params.name)) return;   // 🔐 본인 활성 대화방만
    const name = req.params.name;
    // A) 일반(쌍) 대화방: chats에서 room_msg_ 마지막 메시지 + INSTR 참가자 매칭
    const qPair = `SELECT id, roomId, sender, message, date FROM chats
        WHERE id IN (SELECT MAX(id) FROM chats WHERE roomId LIKE 'room_msg_%' GROUP BY roomId)
          AND INSTR('_' || roomId || '_', '_' || ? || '_') > 0`;
    // B) 💬 주문 대화방(room_ord_): chat_rooms에서 ended=0 인 것만(구매확정 시 ended=1로 목록에서 사라짐) + 마지막 메시지
    const qOrder = `SELECT cr.roomId, cr.buyer, cr.seller, cr.storeName, cr.lastProductName,
                           c.id AS lastMsgId, c.sender AS lastSender, c.message AS lastMsg, c.date AS lastDate,
                           (SELECT status FROM product_orders WHERE ('room_ord_' || id) = cr.roomId) AS orderStatus
                    FROM chat_rooms cr
                    LEFT JOIN chats c ON c.id = (SELECT MAX(id) FROM chats WHERE roomId = cr.roomId)
                    WHERE cr.roomId LIKE 'room_ord_%' AND cr.ended = 0 AND (cr.buyer = ? OR cr.seller = ?)`;
    db.all(qPair, [name], (e1, pairRows) => {
        db.all(qOrder, [name, name], (e2, ordRows) => {
            const out = [];
            (pairRows || []).forEach(r => {
                const parts = String(r.roomId).replace('room_msg_', '').split('_');
                const partnerName = parts.filter(n => n !== name)[0] || '이재준';
                out.push({ roomId: r.roomId, partnerName, lastMsg: r.message, lastDate: r.date, lastMsgId: r.id, lastSender: r.sender, isOrder: false });
            });
            (ordRows || []).forEach(r => {
                const partnerName = (r.buyer === name) ? r.seller : r.buyer;
                // buyer/seller를 함께 반환 → 프론트가 관점별(판매자=주문 치과명 / 구매자=상점명)로 대화방 제목을 구성
                out.push({ roomId: r.roomId, partnerName: partnerName || '', buyer: r.buyer || '', seller: r.seller || '', lastMsg: r.lastMsg || ('[' + (r.lastProductName || '주문') + '] 대화'), lastDate: r.lastDate || '', lastMsgId: r.lastMsgId || 0, lastSender: r.lastSender || '', isOrder: true, storeName: r.storeName || '', productName: r.lastProductName || '', orderStatus: r.orderStatus || '' });
            });
            const tasks = out.map(o => new Promise(resolve => {
                db.get(`SELECT profilePic FROM users WHERE name = ?`, [o.partnerName], (e, u) => { o.partnerPic = u ? u.profilePic : null; resolve(o); });
            }));
            Promise.all(tasks).then(result => {
                result.sort((a, b) => (new Date(b.lastDate || 0).getTime() || 0) - (new Date(a.lastDate || 0).getTime() || 0));
                // 🗑 내가 삭제(퇴장)한 대화방은 목록에서 제외
                db.all(`SELECT roomId FROM chat_hidden WHERE user = ?`, [name], (eh, hrows) => {
                    const hidden = new Set((hrows || []).map(r => r.roomId));
                    res.json(result.filter(r => !hidden.has(r.roomId)));
                });
            }).catch(() => res.json(out));
        });
    });
});

// 🗑 대화방 삭제(퇴장) — 주문 대화방이 아닌 일반 대화방만. 본인 목록에서 숨기고 상대에게 퇴장 안내.
app.post('/api/chat/leave-room', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const roomId = String((req.body && req.body.roomId) || '');
    if (!roomId) return res.status(400).json({ error: 'roomId가 필요합니다.' });
    if (roomId.indexOf('이재준') >= 0) return res.status(400).json({ error: '고객센터 대화방은 삭제할 수 없습니다.' });
    // 내 목록에서만 조용히 제거(종료된 주문방) / 상대에게 퇴장 안내(일반 방)
    const _doHide = (silent) => {
        db.run(`INSERT INTO chat_hidden (user, roomId, hidden_at) VALUES (?, ?, ?)`, [me, roomId, new Date().toISOString()], () => {
            // 🗑 양쪽 참가자가 모두 퇴장하면 DB에서 완전 삭제(대화·방·숨김기록)
            const parts = _roomParticipants(roomId);
            db.all(`SELECT DISTINCT user FROM chat_hidden WHERE roomId = ?`, [roomId], (e2, hrows) => {
                const left = new Set((hrows || []).map(r => r.user));
                const bothLeft = parts.length >= 2 && parts.every(p => left.has(p));
                if (bothLeft) {
                    db.run(`DELETE FROM chats WHERE roomId = ?`, [roomId]);
                    db.run(`DELETE FROM chat_rooms WHERE roomId = ?`, [roomId]);
                    db.run(`DELETE FROM chat_hidden WHERE roomId = ?`, [roomId], () => {});
                    try { _emitToRoomUsers(roomId, 'room_closed', { roomId }); } catch (_) {}
                    return res.json({ success: true, bothLeft: true, deleted: true });
                }
                if (silent) return res.json({ success: true });
                // 상대에게만 퇴장 안내(상대는 계속 방을 볼 수 있음)
                const date = new Date().toLocaleString('ko-KR');
                const msg = '🚪 상대방이 대화방을 퇴장하셨습니다.';
                db.run(`INSERT INTO chats (roomId, sender, senderPic, message, date, created_at) VALUES (?, '__system__', NULL, ?, ?, ?)`, [roomId, msg, date, new Date().toISOString()], function() {
                    try { _emitToRoomUsers(roomId, 'receive_message', { roomId, sender: '__system__', message: msg, id: this.lastID, date }); } catch (_) {}
                    res.json({ success: true });
                });
            });
        });
    };
    if (roomId.startsWith('room_ord_')) {
        // 주문 대화방: 환불/구매확정 등 '종료된 거래'만 나갈 수 있음(진행 중 거래는 보호)
        const orderId = roomId.replace('room_ord_', '');
        db.get(`SELECT status, ended FROM product_orders po LEFT JOIN chat_rooms cr ON cr.roomId = ? WHERE po.id = ?`, [roomId, orderId], (e, ord) => {
            const terminal = ord && ['refunded', 'confirmed', 'cancelled', 'canceled', 'completed', 'done'].indexOf(ord.status) >= 0;
            const closed = ord && ord.ended === 1;
            if (terminal || closed || !ord) return _doHide(true);
            return res.status(400).json({ error: '진행 중인 주문 대화방은 나갈 수 없습니다. (환불·구매확정·취소 후 가능)' });
        });
        return;
    }
    _doHide(false);
});

// ===================== 🚪 회원 탈퇴 =====================
// 계정과 개인 데이터 삭제 + 진행 중 대화방마다 '퇴장' 시스템 메시지(=상대가 나갔을 때와 동일) 전송.
// 재무 원장(transactions/transfers/deposits/withdrawals/refund_requests)은 기록 보존.
app.post('/api/account/withdraw', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    if (isAdminName(me)) return res.status(403).json({ error: '관리자 계정은 탈퇴할 수 없습니다. 먼저 관리자 권한을 다른 계정으로 이전하세요.' });
    // 💰 잔액이 남아 있으면 탈퇴 불가 — 먼저 출금 완료해야 함(잔액 소실 방지)
    db.get(`SELECT balance FROM users WHERE name = ?`, [me], (eb, urow) => {
        if (eb || !urow) return res.status(404).json({ error: '계정을 찾을 수 없습니다.' });
        const bal = Number(urow.balance) || 0;
        if (bal > 0) return res.status(400).json({ error: '남은 잔액 ' + bal.toLocaleString() + '원을 먼저 출금(정산)한 뒤 탈퇴할 수 있습니다.', balance: bal, needWithdrawFunds: true });
        _doWithdrawAccount(me, res);
    });
});
function _doWithdrawAccount(me, res) {
    db.get(`SELECT biz_doc, license_doc FROM users WHERE name = ?`, [me], (e, r) => { if (r) { _dropRegDoc(r.biz_doc); _dropRegDoc(r.license_doc); } db.run(`DELETE FROM merchant_apps WHERE user = ?`, [me]); });   // 심사 서류·신청 정보 삭제
    const LEAVE_MSG = '🚪 상대방이 대화방을 퇴장하셨습니다.';
    const now = new Date().toLocaleString('ko-KR'); const iso = new Date().toISOString();
    // 1) 내가 속한 활성 대화방 수집(개인방 room_msg_ + 주문방 chat_rooms)
    db.all(`SELECT DISTINCT roomId FROM chats WHERE roomId LIKE 'room_msg_%'`, [], (e1, drows) => {
        const dmRooms = (drows || []).map(r => r.roomId).filter(rid => _roomParticipants(rid).includes(me));
        db.all(`SELECT roomId FROM chat_rooms WHERE buyer = ? OR seller = ?`, [me, me], (e2, orows) => {
            const rooms = Array.from(new Set(dmRooms.concat((orows || []).map(r => r.roomId)).filter(Boolean)));
            // 각 방에 이미 상대가 나가지 않았다면 퇴장 안내 + 내 숨김 기록
            db.all(`SELECT roomId, user FROM chat_hidden`, [], (e3, hrows) => {
                const hiddenBy = {}; (hrows || []).forEach(h => { (hiddenBy[h.roomId] = hiddenBy[h.roomId] || new Set()).add(h.user); });
                rooms.forEach(rid => {
                    const others = _roomParticipants(rid).filter(p => p && p !== me);
                    const someoneStays = others.some(o => !(hiddenBy[rid] && hiddenBy[rid].has(o)));
                    db.run(`INSERT INTO chat_hidden (user, roomId, hidden_at) VALUES (?, ?, ?)`, [me, rid, iso], () => {});
                    if (someoneStays) {
                        db.run(`INSERT INTO chats (roomId, sender, senderPic, message, date, created_at) VALUES (?, '__system__', NULL, ?, ?, ?)`, [rid, LEAVE_MSG, now, iso], function () {
                            try { _emitToRoomUsers(rid, 'receive_message', { roomId: rid, sender: '__system__', message: LEAVE_MSG, id: this.lastID, date: now }); } catch (_) {}
                        });
                    }
                });
                // 2) R2 미러 사본 삭제(용량 회수)
                db.all(`SELECT key FROM mirror_files WHERE userName = ?`, [me], (em, mrows) => {
                    const keys = (mrows || []).map(r => r.key).filter(Boolean);
                    if (_r2 && keys.length) { try { const { DeleteObjectsCommand } = require('@aws-sdk/client-s3'); for (let i = 0; i < keys.length; i += 1000) _r2.client.send(new DeleteObjectsCommand({ Bucket: _r2.bucket, Delete: { Objects: keys.slice(i, i + 1000).map(k => ({ Key: k })) } })).catch(() => {}); } catch (_) {} }
                    // 3) 계정 + 개인 데이터 삭제(재무 원장은 보존)
                    db.serialize(() => {
                        db.run(`DELETE FROM users WHERE name = ?`, [me]);
                        db.run(`DELETE FROM friends WHERE userName = ? OR friendName = ?`, [me, me]);
                        db.run(`DELETE FROM push_subs WHERE userName = ?`, [me]);
                        db.run(`DELETE FROM devices WHERE userName = ?`, [me]);
                        db.run(`DELETE FROM mirror_files WHERE userName = ?`, [me]);
                        db.run(`DELETE FROM mirror_prefs WHERE userName = ?`, [me]);
                        db.run(`DELETE FROM guest_shares WHERE owner = ?`, [me]);
                        db.run(`DELETE FROM locked_files WHERE owner = ?`, [me]);
                        db.run(`DELETE FROM favorite_stores WHERE userName = ?`, [me]);
                        db.run(`DELETE FROM products WHERE seller = ?`, [me]);
                        db.run(`DELETE FROM stores WHERE owner = ?`, [me]);
                        // 4) 세션 폐기(재로그인 불가)
                        db.all(`SELECT token FROM sessions WHERE name = ?`, [me], (es, srows) => {
                            (srows || []).forEach(s => SESSIONS.delete(String(s.token)));
                            db.run(`DELETE FROM sessions WHERE name = ?`, [me], () => {
                                res.json({ ok: true, roomsNotified: rooms.length });
                            });
                        });
                    });
                });
            });
        });
    });
}

// 👑 [관리자] 회원 강제 탈퇴 — 대상 회원 계정/개인데이터 삭제(재무 원장 보존). 관리자 계정·본인은 대상 불가.
app.post('/api/admin/members/withdraw', (req, res) => {
    const me = requireAdmin(req, res); if (!me) return;
    const target = String(req.body.name || '').trim();
    if (!target) return res.status(400).json({ error: '대상 회원을 지정하세요.' });
    if (isAdminName(target)) return res.status(403).json({ error: '관리자 계정은 강제 탈퇴할 수 없습니다.' });
    db.get(`SELECT name FROM users WHERE name = ?`, [target], (e, row) => {
        if (e) return res.status(500).json({ error: e.message });
        if (!row) return res.status(404).json({ error: '존재하지 않는 회원입니다.' });
        _doWithdrawAccount(target, res);   // 계정+개인데이터 삭제(대화방 퇴장 안내·R2 사본 정리 포함), 재무 원장은 보존
    });
});

// ⛔ [폐지] 충전/입금 — 잔액 폐지로 종료.
app.post('/api/deposit/request', (req, res) => res.status(410).json({ error: '충전/잔액 기능은 종료되었습니다. 카드로 결제해 주세요.' }));
// ⛔ [폐지] 출금 신청 — 잔액 폐지로 종료. 판매 대금은 등록계좌로 자동 지급됩니다.
app.post('/api/withdraw/request', (req, res) => res.status(410).json({ error: '출금 신청 기능은 종료되었습니다. 판매 대금은 등록계좌로 자동 지급됩니다.' }));
// ⛔ [폐지] 입출금 승인 목록 — 항상 빈 목록.
app.get('/api/admin/actions', (req, res) => { if (!requireAdmin(req, res)) return; res.json({ deposits: [], withdrawals: [] }); });
// ⛔ [폐지] 입출금 승인 — 잔액/입출금 종료로 비활성.
app.post('/api/admin/approve', (req, res) => {
    if (!requireAdmin(req, res)) return;
    return res.status(410).json({ error: '입출금 승인 기능은 종료되었습니다.' });
    // eslint-disable-next-line no-unreachable
    const { type, id, userName } = req.body; const amount = Number(req.body.amount) || 0;
    if(type === 'deposit_direct') {
        db.serialize(() => { db.run(`UPDATE users SET balance = balance + ? WHERE name = ?`, [amount, userName]); db.run(`UPDATE deposits SET status = '승인_증액' WHERE id = ?`, [id], () => res.json({ success: true })); });
    } else if (type === 'withdraw') { db.run(`UPDATE withdrawals SET status = '승인출금완료' WHERE id = ?`, [id], () => res.json({ success: true })); }
    else if (type === 'withdraw_reject') {
        // ↩️ 출금 거절/취소: 신청 시 즉시 차감했던 금액을 원자적으로 재크레딧 + 상태 '반려'. 상태 조건부 플립으로 1회만(이중 재크레딧 차단).
        db.get(`SELECT name, amount, status FROM withdrawals WHERE id = ?`, [id], (ge, w) => {
            if (ge) return res.status(500).json({ error: ge.message });
            if (!w) return res.status(404).json({ error: '출금 신청을 찾을 수 없습니다.' });
            _tx(() => {
                db.run('BEGIN IMMEDIATE');
                db.run(`UPDATE withdrawals SET status = '반려' WHERE id = ? AND status = '대기'`, [id], function(ue) {
                    if (ue) { db.run('ROLLBACK'); return res.status(500).json({ error: ue.message }); }
                    if (this.changes === 0) { db.run('ROLLBACK'); return res.status(400).json({ error: '이미 처리된 출금 신청입니다.' }); }
                    db.run(`UPDATE users SET balance = balance + ? WHERE name = ?`, [w.amount, w.name], function(ce) {
                        if (ce) { db.run('ROLLBACK'); return res.status(500).json({ error: ce.message }); }
                        db.run('COMMIT', () => res.json({ success: true, rejected: true, recredited: w.amount }));
                    });
                });
            });
        });
    }
    else { res.status(400).json({ error: '알 수 없는 승인 유형입니다.' }); }
});

// ⛔ [폐지] 회원 간 송금 — 정산 자동지급(등록계좌 직접) 전환에 따라 폐지됨.
app.post('/api/transfer', (req, res) => {
    return res.status(410).json({ error: '회원 간 송금 기능은 종료되었습니다.' });
    // eslint-disable-next-line no-unreachable
    const sender = requireUser(req, res); if (!sender) return;   // ★신원=토큰(본문 sender 무시) → 타인 명의 송금 차단
    const amount = Math.floor(Number(req.body.amount) || 0);
    const receiver = String(req.body.receiver || '');
    // ★보안★ 음수/0 금지(음수 송금=역방향 탈취 방지), 자기송금 금지, 수신자 존재 확인
    if (!(amount > 0)) return res.status(400).json({ error: "송금액은 1 이상이어야 합니다." });
    if (!sender || !receiver) return res.status(400).json({ error: "보내는/받는 사람이 필요합니다." });
    if (sender === receiver) return res.status(400).json({ error: "자기 자신에게는 송금할 수 없습니다." });
    db.get(`SELECT name FROM users WHERE name = ?`, [receiver], (er, rRow) => {
        if (!rRow) return res.status(404).json({ error: "받는 사람 계정이 없습니다." });
        const rawDate = new Date().toISOString(); const date = new Date().toLocaleString('ko-KR');
        _tx(() => {
            db.run('BEGIN IMMEDIATE');
            // 잔액 가드 원자화: balance >= amount 조건부 차감 → changes=0이면 잔액부족으로 롤백
            db.run(`UPDATE users SET balance = balance - ? WHERE name = ? AND balance >= ?`, [amount, sender, amount], function(e2) {
                if (e2 || this.changes === 0) { db.run('ROLLBACK'); return res.status(400).json({ error: "잔액 부족 또는 계정 오류" }); }
                db.run(`UPDATE users SET balance = balance + ? WHERE name = ?`, [amount, receiver]);
                db.run(`INSERT INTO transfers (sender, receiver, amount, date, rawDate) VALUES (?, ?, ?, ?, ?)`, [sender, receiver, amount, date, rawDate]);
                db.run('COMMIT', () => res.json({ success: true }));
            });
        });
    });
});

// ===================== 🔒💰 전송 파일 잠금(금액/암호) =====================
// 전송 시 sender가 금액·암호를 선택 지정 → 실제 R2 URL은 서버 보관, 수신자가 결제/암호 통과 시에만 URL 전달.
// 둘 다 미설정이면 클라가 이 API를 쓰지 않고 기존처럼 URL을 그대로 첨부(동작 동일).
app.post('/api/lockfile/create', (req, res) => {
    const owner = requireUser(req, res); if (!owner) return;
    const url = String(req.body.url || '');
    const fileName = String(req.body.fileName || 'file');
    const mime = String(req.body.mime || 'application/octet-stream');
    const size = Math.max(0, Math.floor(Number(req.body.size) || 0));
    const price = Math.max(0, Math.floor(Number(req.body.price) || 0));
    const password = req.body.password == null ? '' : String(req.body.password);
    if (!url) return res.status(400).json({ error: 'url이 필요합니다.' });
    if (price === 0 && !password) return res.status(400).json({ error: '금액 또는 암호 중 하나는 지정해야 합니다.' });
    const token = crypto.randomBytes(16).toString('hex');
    const pwHash = password ? hashPassword(password) : '';
    db.run(`INSERT INTO locked_files (token, owner, fileName, url, mime, size, price, pwHash, createdAt) VALUES (?,?,?,?,?,?,?,?,?)`,
        [token, owner, fileName, url, mime, size, price, pwHash, Date.now()], function (e) {
            if (e) return res.status(500).json({ error: '저장 실패' });
            res.json({ ok: true, token, price, hasPw: !!password });
        });
});
// 잠금 파일 메타(잠금 상태 렌더용) — URL은 절대 포함하지 않음
app.get('/api/lockfile/:token/info', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    db.get(`SELECT owner, fileName, mime, size, price, pwHash FROM locked_files WHERE token = ?`, [req.params.token], (e, row) => {
        if (e || !row) return res.status(404).json({ error: '없는 파일입니다.' });
        db.get(`SELECT paid FROM locked_file_unlocks WHERE token = ? AND userName = ?`, [req.params.token, me], (e2, u) => {
            res.json({ owner: row.owner, fileName: row.fileName, mime: row.mime, size: row.size, price: row.price, hasPw: !!row.pwHash, isOwner: row.owner === me, unlocked: (row.owner === me) || !!u });
        });
    });
});
// 잠금 해제(암호 검증 + 금액 결제) → 성공 시 실제 URL 전달. 이미 해제한 사용자는 재결제 없이 재발급.
app.post('/api/lockfile/:token/open', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const token = req.params.token;
    const password = req.body.password == null ? '' : String(req.body.password);
    db.get(`SELECT * FROM locked_files WHERE token = ?`, [token], (e, row) => {
        if (e || !row) return res.status(404).json({ error: '없는 파일입니다.' });
        const done = () => res.json({ ok: true, url: row.url, fileName: row.fileName, mime: row.mime, size: row.size });
        if (row.owner === me) return done();   // 소유자는 무료
        db.get(`SELECT paid FROM locked_file_unlocks WHERE token = ? AND userName = ?`, [token, me], (e2, u) => {
            if (u) return done();   // 이미 해제(결제)함 → 재발급
            if (row.pwHash && !verifyPassword(password, row.pwHash)) return res.status(403).json({ error: '암호가 일치하지 않습니다.', needPw: true });
            if (row.price > 0) {
                const rawDate = new Date().toISOString(); const date = new Date().toLocaleString('ko-KR');
                _tx(() => {
                    db.run('BEGIN IMMEDIATE');
                    db.run(`UPDATE users SET balance = balance - ? WHERE name = ? AND balance >= ?`, [row.price, me, row.price], function (ue) {
                        if (ue || this.changes === 0) { db.run('ROLLBACK'); return res.status(400).json({ error: '잔액이 부족합니다.', needPay: true, price: row.price }); }
                        db.run(`UPDATE users SET balance = balance + ? WHERE name = ?`, [row.price, row.owner]);
                        db.run(`INSERT INTO transfers (sender, receiver, amount, date, rawDate) VALUES (?, ?, ?, ?, ?)`, [me, row.owner, row.price, date, rawDate]);
                        db.run(`INSERT OR IGNORE INTO locked_file_unlocks (token, userName, at, paid) VALUES (?,?,?,1)`, [token, me, Date.now()]);
                        db.run('COMMIT', () => done());
                    });
                });
            } else {
                db.run(`INSERT OR IGNORE INTO locked_file_unlocks (token, userName, at, paid) VALUES (?,?,?,0)`, [token, me, Date.now()], () => done());
            }
        });
    });
});

// ☁️ 클라우드 저장 용량 — 100MB 무료(미구독). 구독 등급별 용량 연동.
const CLOUD_FREE_BYTES = 100 * 1024 * 1024;
const CLOUD_PRICE_PER_GB = 60;
// ☁️ 클라우드저장소 — 무료 100MB 초과분은 GB당 월요금(cloud_gb_price, 기본 25원/GB = 100GB 2,500원)으로 용량 구독.
const GB_BYTES = 1024 * 1024 * 1024;
const CLOUD_SHARE_DAYS = 14;   // ☁️🤝 공유 접근 권한 유효기간(일) — 받는 사람은 이 기간 동안 열람·다운로드 가능
const CLOUD_CAP_OPTIONS = [100, 500, 1024, 5120];   // 구독 선택 용량(GB): 100GB·500GB·1TB·5TB
let CLOUD_GB_PRICE = 50;   // 원/GB (설정에서 로드, 기본 50 = 100GB 5,000원)
function _loadCloudGbPrice(cb) {
    db.get(`SELECT value FROM settings WHERE key='cloud_gb_price'`, [], (e, r) => {
        const v = Math.max(1, Math.floor(Number(r && r.value) || 50));
        CLOUD_GB_PRICE = v; if (cb) cb(v);
    });
}
setTimeout(() => _loadCloudGbPrice(), 1600);
function _cloudOptions() { return CLOUD_CAP_OPTIONS.map(gb => ({ gb, price: Math.round(gb * CLOUD_GB_PRICE) })); }
app.get('/api/cloud/usage/:name', (req, res) => {
    db.get(`SELECT purchasedBytes, usedBytes FROM cloud_storage WHERE name = ?`, [req.params.name], (err, row) => {
        const purchased = (row && row.purchasedBytes) || 0;
        const used = (row && row.usedBytes) || 0;
        res.json({ freeBytes: CLOUD_FREE_BYTES, purchasedBytes: purchased, quotaBytes: CLOUD_FREE_BYTES + purchased, usedBytes: used, pricePerGB: CLOUD_PRICE_PER_GB });
    });
});
app.post('/api/cloud/purchase', (req, res) => {
    const name = requireUser(req, res); if (!name) return;   // ★신원=토큰
    const gb = Number(req.body.gb) || 0;
    if (!name || gb <= 0) return res.status(400).json({ error: '구매할 용량(GB)을 확인하세요' });
    const price = Math.round(gb * CLOUD_PRICE_PER_GB);
    const addBytes = Math.round(gb * 1024 * 1024 * 1024);
    const date = new Date().toLocaleString('ko-KR'); const rawDate = new Date().toISOString();
    // 원자적 잔액 차감(BEGIN IMMEDIATE + balance>=? 조건부 + changes 가드) → /api/transfer와 동일 패턴. 스토리지 크레딧도 같은 트랜잭션 안에서 처리.
    _tx(() => {
        db.run('BEGIN IMMEDIATE');
        db.run(`UPDATE users SET balance = balance - ? WHERE name = ? AND balance >= ?`, [price, name, price], function(ue) {
            if (ue) { db.run('ROLLBACK'); return res.status(500).json({ error: ue.message }); }
            if (this.changes === 0) {
                db.run('ROLLBACK');
                return db.get(`SELECT balance FROM users WHERE name = ?`, [name], (e2, u) => {
                    if (!u) return res.status(404).json({ error: '회원을 찾을 수 없습니다' });
                    const bal = u.balance || 0;
                    res.status(400).json({ error: `지갑 잔액 부족 (필요 ${price.toLocaleString()}원 / 보유 ${bal.toLocaleString()}원)`, insufficient: true, need: price, balance: bal, shortfall: price - bal });
                });
            }
            db.run(`INSERT INTO cloud_storage (name, purchasedBytes, usedBytes) VALUES (?, ?, 0) ON CONFLICT(name) DO UPDATE SET purchasedBytes = purchasedBytes + ?`, [name, addBytes, addBytes]);
            db.run(`INSERT INTO transfers (sender, receiver, amount, date, rawDate) VALUES (?, ?, ?, ?, ?)`, [name, 'Alpha K 스토리지 충전', price, date, rawDate]);
            db.run('COMMIT', () => {
                db.get(`SELECT balance FROM users WHERE name = ?`, [name], (e3, u2) => {
                    db.get(`SELECT purchasedBytes FROM cloud_storage WHERE name = ?`, [name], (e2, row) => {
                        const purchased = (row && row.purchasedBytes) || 0;
                        res.json({ success: true, price: price, addedGB: gb, balance: (u2 && u2.balance) || 0, quotaBytes: CLOUD_FREE_BYTES + purchased });
                    });
                });
            });
        });
    });
});
app.post('/api/cloud/usage', (req, res) => {
    const name = req.body.name; const usedBytes = Math.max(0, Number(req.body.usedBytes) || 0);
    if (!name) return res.status(400).json({ error: 'name 누락' });
    db.run(`INSERT INTO cloud_storage (name, purchasedBytes, usedBytes) VALUES (?, 0, ?) ON CONFLICT(name) DO UPDATE SET usedBytes = ?`, [name, usedBytes, usedBytes], (err) => {
        if (err) return res.status(500).json({ error: err.message });
        res.json({ success: true });
    });
});

// ===================== ☁️ [항목5] 로컬 공유폴더 R2 미러 백업(유료 옵션) =====================
// 원하는 사용자만 클라우드 지갑(cloud_storage, GB당 60원)으로 결제해 공유폴더 파일을 R2에 백업.
// 원본 손실(디스크 고장) 대비 클라우드 사본. 업로드=브라우저→R2 프리사인 PUT(무료 egress), 복원=프리사인 GET.
function _mirrorKey(user, rpath) { return 'mirror/' + crypto.createHash('sha1').update(user + '|' + rpath).digest('hex'); }
function _mirrorUsage(name, cb) {   // cb(err, {used, quota, purchased, enabled, tier, subBytes})
    db.get(`SELECT COALESCE(SUM(size),0) AS used FROM mirror_files WHERE userName = ?`, [name], (e, r) => {
        if (e) return cb(e);
        db.get(`SELECT purchasedBytes FROM cloud_storage WHERE name = ?`, [name], (e2, c) => {
            db.get(`SELECT enabled FROM mirror_prefs WHERE userName = ?`, [name], (e3, p) => {
                // ☁️ 활성 구독 용량(capacity_gb) → 저장 용량 연동. 구버전 구독(capacity_gb=0)은 금액/GB요금으로 환산.
                db.get(`SELECT id, amount, capacity_gb FROM subscriptions WHERE owner=? AND kind='backup' AND status='active' ORDER BY id DESC LIMIT 1`, [name], (e4, sub) => {
                    const purchased = (c && c.purchasedBytes) || 0;
                    let capGb = sub ? Math.max(0, Math.floor(Number(sub.capacity_gb) || 0)) : 0;
                    if (sub && !capGb && Number(sub.amount) > 0 && CLOUD_GB_PRICE > 0) {
                        capGb = Math.max(1, Math.round(Number(sub.amount) / CLOUD_GB_PRICE));   // 구버전 보정
                        db.run(`UPDATE subscriptions SET capacity_gb=? WHERE id=?`, [capGb, sub.id], () => {});   // 영구 백필
                    }
                    const subBytes = capGb * GB_BYTES;
                    const tierLabel = capGb ? (capGb >= 1024 ? ((capGb / 1024) + 'TB') : (capGb + 'GB')) : null;
                    cb(null, { used: (r && r.used) || 0, purchased, subBytes, capacityGb: capGb, tierLabel, quota: CLOUD_FREE_BYTES + purchased + subBytes, enabled: !!(p && p.enabled) });
                });
            });
        });
    });
}
// ☁️ 미러 서비스 전역 스위치 — 관리자가 껐다 켠다. DB 값을 메모리에 캐시해 매 요청 조회를 피한다.
let MIRROR_SERVICE_ON = false;
function _loadMirrorFlag(cb) {
    db.get(`SELECT value FROM settings WHERE key='mirror_enabled'`, [], (e, r) => {
        MIRROR_SERVICE_ON = String((r && r.value) || '0') === '1';
        if (cb) cb(MIRROR_SERVICE_ON);
    });
}
setTimeout(() => _loadMirrorFlag(), 1500);
// 새 백업을 만드는 지점에서만 쓴다(목록·복원은 중지 중에도 허용).
function requireMirrorOn(req, res) {
    if (MIRROR_SERVICE_ON) return true;
    res.status(503).json({ error: '클라우드 미러 백업이 현재 중지되어 있습니다. (관리자 설정)', disabled: true });
    return false;
}
// ☁️🔁 자동 동기화 전역 스위치 — 기본 ON. 연결된 모든 폴더를 무료 100MB 내 자동 백업(수동 미러와 독립).
let AUTO_SYNC_ON = true;
function _loadAutoSyncFlag(cb) {
    db.get(`SELECT value FROM settings WHERE key='auto_sync_enabled'`, [], (e, r) => {
        AUTO_SYNC_ON = String((r && r.value) || '1') === '1';   // 행이 없으면 기본 ON
        if (cb) cb(AUTO_SYNC_ON);
    });
}
setTimeout(() => _loadAutoSyncFlag(), 1500);
// 자동 동기화 요청(req.body.auto)은 수동 미러 중지 중에도 허용(전역 auto 스위치만 따름). 용량 초과는 402로 별도 처리.
function allowMirrorWrite(req, res) {
    if (req.body && req.body.auto) {
        if (AUTO_SYNC_ON) return true;
        res.status(503).json({ error: '자동 클라우드 동기화가 중지되어 있습니다. (관리자 설정)', disabled: true });
        return false;
    }
    return requireMirrorOn(req, res);
}
app.get('/api/admin/autosync-flag', (req, res) => { if (!requireAdmin(req, res)) return; res.json({ enabled: AUTO_SYNC_ON }); });
app.post('/api/admin/autosync-flag', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const on = req.body.enabled ? '1' : '0';
    db.run(`INSERT INTO settings (key, value) VALUES ('auto_sync_enabled', ?) ON CONFLICT(key) DO UPDATE SET value=?`, [on, on], (e) => {
        if (e) return res.status(500).json({ error: e.message });
        _loadAutoSyncFlag(() => res.json({ ok: true, enabled: AUTO_SYNC_ON }));
    });
});
// 🛠 Admin: 미러 서비스 on/off 조회·변경
app.get('/api/admin/mirror-flag', (req, res) => {
    if (!requireAdmin(req, res)) return;
    res.json({ enabled: MIRROR_SERVICE_ON });
});
app.post('/api/admin/mirror-flag', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const on = (req.body && (req.body.enabled === true || req.body.enabled === 1 || req.body.enabled === '1')) ? '1' : '0';
    db.run(`INSERT INTO settings (key, value) VALUES ('mirror_enabled', ?) ON CONFLICT(key) DO UPDATE SET value=?`, [on, on], (e) => {
        if (e) return res.status(500).json({ error: e.message });
        _loadMirrorFlag(() => res.json({ ok: true, enabled: MIRROR_SERVICE_ON }));
    });
});
app.get('/api/mirror/status', (req, res) => {
    const name = requireUser(req, res); if (!name) return;
    _mirrorUsage(name, (e, u) => { if (e) return res.status(500).json({ error: e.message }); res.json(Object.assign({ freeBytes: CLOUD_FREE_BYTES, pricePerGB: CLOUD_PRICE_PER_GB, r2: !!_r2, serviceEnabled: MIRROR_SERVICE_ON }, u)); });
});
app.post('/api/mirror/enable', (req, res) => {
    const name = requireUser(req, res); if (!name) return;
    if (!requireMirrorOn(req, res)) return;
    const on = req.body.on ? 1 : 0;
    db.run(`INSERT INTO mirror_prefs (userName, enabled) VALUES (?, ?) ON CONFLICT(userName) DO UPDATE SET enabled = ?`, [name, on, on], (e) => {
        if (e) return res.status(500).json({ error: e.message });
        res.json({ ok: true, enabled: !!on });
    });
});
// ☁️🔁 [공유폴더 백업 구독] 상태 — 구독여부·월요금·등록카드·결제가능 플래그. 클라우드 버튼이 이걸로 흐름을 결정.
app.get('/api/mirror/subscription', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    db.get(`SELECT * FROM subscriptions WHERE owner=? AND kind='backup' AND status IN ('active','paused','failed') ORDER BY id DESC LIMIT 1`, [me], (e, sub) => {
        db.get(`SELECT id, cardMaskNo, issuerName FROM billing_keys WHERE owner=? AND status='active' ORDER BY id DESC LIMIT 1`, [me], (e2, card) => {
            {
                const curGb = sub ? Math.max(0, Math.floor(Number(sub.capacity_gb) || 0)) : 0;
                const opts = _cloudOptions();
                res.json({ active: !!(sub && sub.status === 'active'), status: sub ? sub.status : null, subId: sub ? sub.id : null, nextChargeAt: sub ? sub.nextChargeAt : null, cancelAt: sub ? (sub.cancel_at || null) : null, canceling: !!(sub && sub.cancel_at), hasCard: !!card, cardMaskNo: card ? card.cardMaskNo : '', issuerName: card ? card.issuerName : '', billingEnabled: PG_PROVIDER === 'kicc', sim: _kiccIsSim(),
                    gbPrice: CLOUD_GB_PRICE, options: opts, capacityGb: curGb, amount: sub ? sub.amount : 0, price: (opts[0] ? opts[0].price : 2500) });
            }
        });
    });
});
// ☁️🔁 구독 시작 — 등록카드로 월 구독 생성 + 즉시 1회 결제 + 미러(백업) 활성화. 카드 없으면 needCard.
app.post('/api/mirror/subscribe', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    if (PG_PROVIDER !== 'kicc') return res.status(400).json({ error: '카드결제(PG)가 활성화되어야 백업 구독을 이용할 수 있습니다.' });
    // ✅ 정기결제(자동갱신) 동의 필수 — 전자상거래법상 사전 동의 확인
    const agreed = !!(req.body && (req.body.agreed === true || req.body.agreed === 1 || req.body.agreed === '1'));
    if (!agreed) return res.status(400).json({ error: '정기결제(매월 자동결제) 동의가 필요합니다.', needConsent: true });
    db.get(`SELECT * FROM billing_keys WHERE owner=? AND status='active' ORDER BY id DESC LIMIT 1`, [me], (e, card) => {
        if (e) return res.status(500).json({ error: e.message });
        if (!card) return res.status(409).json({ error: '등록된 결제 카드가 없습니다. 먼저 카드를 등록하세요.', needCard: true });
        db.get(`SELECT id FROM subscriptions WHERE owner=? AND kind='backup' AND status='active'`, [me], (e2, ex) => {
            if (ex) { db.run(`INSERT INTO mirror_prefs (userName, enabled) VALUES (?,1) ON CONFLICT(userName) DO UPDATE SET enabled=1`, [me]); return res.json({ ok: true, already: true, subId: ex.id, enabled: true }); }
            {
                // ☁️ 용량 선택(GB) — gb 지정 시 그 용량, 미지정 시 최소 옵션. 금액 = gb × GB당요금.
                let gb = Math.max(0, Math.floor(Number(req.body && req.body.gb) || 0));
                if (!CLOUD_CAP_OPTIONS.includes(gb)) gb = CLOUD_CAP_OPTIONS[0];
                const amount = Math.round(gb * CLOUD_GB_PRICE);
                const capLabel = gb >= 1024 ? ((gb / 1024) + 'TB') : (gb + 'GB');
                const goods = 'Alpha K 클라우드저장소 (' + capLabel + ')';
                const now = new Date(); const next = _addIntervalISO(now.toISOString(), 'monthly', 1);
                db.run(`INSERT INTO subscriptions (owner, billingId, seller, amount, goodsName, intervalType, intervalCount, nextChargeAt, status, kind, label, capacity_gb, consent_at, created_at, updated_at) VALUES (?,?,?,?,?, 'monthly', 1, ?, 'active', 'backup', ?, ?, ?, ?, ?)`,
                    [me, card.id, _adminAccount(), amount, goods, next, ('클라우드저장소 ' + capLabel), gb, now.toISOString(), now.toISOString(), now.toISOString()], function (ie) {
                        if (ie) return res.status(500).json({ error: ie.message });
                        const subId = this.lastID;
                        db.run(`INSERT INTO mirror_prefs (userName, enabled) VALUES (?,1) ON CONFLICT(userName) DO UPDATE SET enabled=1`, [me]);   // 백업 즉시 활성화
                        _billingCharge({ billingId: card.id, amount, goodsName: goods, seller: _adminAccount(), subscriptionId: subId }, (err, out) => {
                            if (err) { db.run(`UPDATE subscriptions SET failCount=1, updated_at=? WHERE id=?`, [new Date().toISOString(), subId]); return res.json({ ok: true, subId, enabled: true, gb: gb, firstCharge: { ok: false, error: err.message } }); }
                            db.run(`UPDATE subscriptions SET lastChargedAt=?, lastPgCno=? WHERE id=?`, [new Date().toISOString(), out.tid || null, subId]);
                            res.json({ ok: true, subId, enabled: true, gb: gb, firstCharge: { ok: true, amount: out.amount, approvalNo: out.approvalNo } });
                        });
                    });
            }
        });
    });
});
// ☁️🔁 구독 해지 — 백업 구독 취소 + 미러 비활성(복원/목록은 계속 가능).
app.post('/api/mirror/unsubscribe', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    // 월할 유지: 결제한 기간(nextChargeAt)까지 이용 후 만료. 기간이 없으면 즉시 해지.
    db.get(`SELECT id, nextChargeAt FROM subscriptions WHERE owner=? AND kind='backup' AND status='active' ORDER BY id DESC LIMIT 1`, [me], (e, sub) => {
        const now = new Date();
        if (sub && sub.nextChargeAt && new Date(sub.nextChargeAt) > now) {
            db.run(`UPDATE subscriptions SET cancel_at=?, updated_at=? WHERE id=?`, [sub.nextChargeAt, now.toISOString(), sub.id], () => res.json({ ok: true, canceling: true, cancelAt: sub.nextChargeAt }));
        } else {
            db.run(`UPDATE subscriptions SET status='canceled', updated_at=? WHERE owner=? AND kind='backup' AND status IN ('active','paused','failed')`, [now.toISOString(), me], function () {
                db.run(`INSERT INTO mirror_prefs (userName, enabled) VALUES (?,0) ON CONFLICT(userName) DO UPDATE SET enabled=0`, [me], () => res.json({ ok: true }));
            });
        }
    });
});
// ☁️ 용량 변경(증설/감축) — 활성 구독의 capacity_gb·amount·goodsName 갱신. 용량은 즉시 반영, 변경 금액은 다음 청구부터 적용.
//    구독이 없으면 신규 구독으로 안내(needSubscribe).
app.post('/api/mirror/change-capacity', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    let gb = Math.max(0, Math.floor(Number(req.body && req.body.gb) || 0));
    if (!CLOUD_CAP_OPTIONS.includes(gb)) return res.status(400).json({ error: '선택 가능한 용량이 아닙니다.' });
    db.get(`SELECT id FROM subscriptions WHERE owner=? AND kind='backup' AND status='active' ORDER BY id DESC LIMIT 1`, [me], (e, sub) => {
        if (e) return res.status(500).json({ error: e.message });
        if (!sub) return res.status(409).json({ error: '활성 구독이 없습니다. 먼저 구독하세요.', needSubscribe: true });
        const amount = Math.round(gb * CLOUD_GB_PRICE);
        const capLabel = gb >= 1024 ? ((gb / 1024) + 'TB') : (gb + 'GB');
        const goods = 'Alpha K 클라우드저장소 (' + capLabel + ')';
        db.run(`UPDATE subscriptions SET capacity_gb=?, amount=?, goodsName=?, label=?, updated_at=? WHERE id=?`,
            [gb, amount, goods, ('클라우드저장소 ' + capLabel), new Date().toISOString(), sub.id], (ue) => {
                if (ue) return res.status(500).json({ error: ue.message });
                res.json({ ok: true, gb, amount, capLabel });
            });
    });
});
// ☁️ [관리자] 백업 월 구독료 설정
app.post('/api/admin/backup-price', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const price = Math.floor(Number(req.body.price) || 0);
    if (!(price >= 0)) return res.status(400).json({ error: '금액을 확인하세요.' });
    db.run(`INSERT INTO settings(key,value) VALUES('backup_sub_price',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value`, [String(price)], () => res.json({ ok: true, price }));
});
// 💰 운영 재무 현황 — 월 고정 운영비(서버/AWS 등, 관리자 입력) + R2 변동비(추정) + 클라우드저장소 구독 매출. 실제 비용 예측용.
app.get('/api/admin/ops-finance', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const out = { fixedKrw: 0, subPrice: 9900, subCount: 0, subMonthlyKrw: 0, r2Bytes: 0, r2FreeBytes: (10 * 1024 * 1024 * 1024), usdPerGB: 0.015, usdKrw: 1380, gbPrice: CLOUD_GB_PRICE };
    db.get(`SELECT value FROM settings WHERE key='ops_fixed_krw'`, [], (e1, r1) => {
        out.fixedKrw = Math.max(0, Math.floor(Number(r1 && r1.value) || 0));
        db.get(`SELECT value FROM settings WHERE key='backup_sub_price'`, [], (e2, r2) => {
            out.subPrice = Math.max(0, Math.floor(Number(r2 && r2.value) || 9900));
            // 활성 클라우드저장소 구독 수·월매출(구독 amount 합)
            db.all(`SELECT amount FROM subscriptions WHERE kind='backup' AND status='active'`, [], (e3, subs) => {
                subs = subs || []; out.subCount = subs.length;
                out.subMonthlyKrw = subs.reduce((s, x) => s + (Math.floor(Number(x.amount) || 0)), 0);
                // R2 총 사용량(미러 + 구매 저장 등은 mirror_files/cloud_storage 기준 근사)
                db.get(`SELECT COALESCE(SUM(size),0) AS b FROM mirror_files`, [], (e4, r4) => {
                    out.r2Bytes = Number(r4 && r4.b) || 0;
                    const GB = out.r2Bytes / (1024 * 1024 * 1024), freeGB = out.r2FreeBytes / (1024 * 1024 * 1024);
                    const billGB = Math.max(0, GB - freeGB);
                    out.r2Krw = Math.round(billGB * out.usdPerGB * out.usdKrw);
                    out.totalCostKrw = out.fixedKrw + out.r2Krw;        // 예상 월 총 운영비
                    out.netKrw = out.subMonthlyKrw - out.totalCostKrw;  // 순손익(구독매출 - 운영비)
                    res.json(out);
                });
            });
        });
    });
});
// ☁️ [관리자] 클라우드저장소 GB당 월요금 조회·설정 (기본 25원/GB = 100GB 2,500원)
app.get('/api/admin/cloud-gb-price', (req, res) => {
    if (!requireAdmin(req, res)) return;
    res.json({ gbPrice: CLOUD_GB_PRICE, options: _cloudOptions() });
});
app.post('/api/admin/cloud-gb-price', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const v = Math.max(1, Math.floor(Number(req.body.gbPrice) || 0));
    if (!(v >= 1)) return res.status(400).json({ error: 'GB당 요금을 확인하세요.' });
    db.run(`INSERT INTO settings(key,value) VALUES('cloud_gb_price',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value`, [String(v)], (e) => {
        if (e) return res.status(500).json({ error: e.message });
        _loadCloudGbPrice(() => res.json({ ok: true, gbPrice: CLOUD_GB_PRICE, options: _cloudOptions() }));
    });
});
// 🧹 [관리자] 클라우드 저장소·구독 테스트 데이터 초기화 — 깨끗한 상태에서 흐름 점검용.
//    삭제: 클라우드 구독(backup) + 미러 파일 DB + 저장소 사용량 + 미러 on/off + R2의 mirror/ 오브젝트(가능 시).
app.post('/api/admin/cloud-reset', async (req, res) => {
    if (!requireAdmin(req, res)) return;
    const run = (sql) => new Promise(r => db.run(sql, function () { r(this ? this.changes : 0); }));
    try {
        const subs = await run(`DELETE FROM subscriptions WHERE kind='backup'`);
        const mf = await run(`DELETE FROM mirror_files`);
        const cs = await run(`DELETE FROM cloud_storage`);
        await run(`DELETE FROM mirror_prefs`);
        await run(`DELETE FROM mirror_shares`);
        await run(`DELETE FROM mirror_excludes`);
        let r2Deleted = 0;
        try {
            if (_r2) {
                const { ListObjectsV2Command, DeleteObjectsCommand } = require('@aws-sdk/client-s3');
                let token;
                do {
                    const out = await _r2.client.send(new ListObjectsV2Command({ Bucket: _r2.bucket, Prefix: 'mirror/', ContinuationToken: token }));
                    const keys = (out.Contents || []).map(o => ({ Key: o.Key }));
                    if (keys.length) { await _r2.client.send(new DeleteObjectsCommand({ Bucket: _r2.bucket, Delete: { Objects: keys } })); r2Deleted += keys.length; }
                    token = out.IsTruncated ? out.NextContinuationToken : null;
                } while (token);
            }
        } catch (e) { console.warn('[cloud-reset] R2 정리 일부 실패:', e && e.message); }
        res.json({ ok: true, subscriptions: subs, mirrorFiles: mf, cloudStorage: cs, r2Deleted });
    } catch (e) { res.status(500).json({ error: e.message }); }
});
app.post('/api/admin/ops-fixed', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const krw = Math.max(0, Math.floor(Number(req.body.fixedKrw) || 0));
    db.run(`INSERT INTO settings(key,value) VALUES('ops_fixed_krw',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value`, [String(krw)], (e) => {
        if (e) return res.status(500).json({ error: e.message });
        res.json({ ok: true, fixedKrw: krw });
    });
});
// ☁️ AWS 실시간 비용(이번 달 MTD) — Cost Explorer. 자격증명=EC2 IAM 역할(ce:GetCostAndUsage) 또는 env AWS_ACCESS_KEY_ID/SECRET.
let _awsCostCache = { at: 0, data: null };
app.get('/api/admin/aws-cost', async (req, res) => {
    if (!requireAdmin(req, res)) return;
    // CE는 요청당 $0.01 → 10분 캐시
    if (_awsCostCache.data && (Date.now() - _awsCostCache.at) < 10 * 60 * 1000) return res.json(_awsCostCache.data);
    let CE; try { CE = require('@aws-sdk/client-cost-explorer'); } catch (_) { return res.json({ configured: false, reason: 'package', msg: '@aws-sdk/client-cost-explorer 미설치' }); }
    try {
        const client = new CE.CostExplorerClient({ region: 'us-east-1' });   // 자격증명 체인: env → 공유설정 → EC2 IAM 역할
        const now = new Date(); const y = now.getUTCFullYear(), m = now.getUTCMonth();
        const start = new Date(Date.UTC(y, m, 1)).toISOString().slice(0, 10);
        const end = new Date(Date.UTC(y, m + 1, 1)).toISOString().slice(0, 10);
        const out = await client.send(new CE.GetCostAndUsageCommand({ TimePeriod: { Start: start, End: end }, Granularity: 'MONTHLY', Metrics: ['UnblendedCost'] }));
        const r0 = (out.ResultsByTime && out.ResultsByTime[0]) || {}; const amt = r0.Total && r0.Total.UnblendedCost;
        const usd = Number(amt && amt.Amount) || 0; const krw = Math.round(usd * 1380);
        const data = { configured: true, usd, unit: (amt && amt.Unit) || 'USD', krw, start, end };
        _awsCostCache = { at: Date.now(), data };
        res.json(data);
    } catch (e) {
        res.json({ configured: false, reason: 'error', msg: String((e && e.message) || e) });
    }
});
app.post('/api/mirror/upload-url', (req, res) => {
    const name = requireUser(req, res); if (!name) return;
    if (!allowMirrorWrite(req, res)) return;
    if (!_r2) return res.status(400).json({ error: 'R2 미설정' });
    const rpath = String(req.body.rpath || ''); const size = Math.max(0, Math.floor(Number(req.body.size) || 0)); const mime = String(req.body.mime || 'application/octet-stream');
    if (!rpath) return res.status(400).json({ error: 'rpath 필요' });
    _mirrorUsage(name, (e, u) => {
        if (e) return res.status(500).json({ error: e.message });
        db.get(`SELECT size FROM mirror_files WHERE userName = ? AND rpath = ?`, [name, rpath], (e2, ex) => {
            const usedExcl = u.used - ((ex && ex.size) || 0);
            if (usedExcl + size > u.quota) return res.status(402).json({ error: '클라우드 용량이 부족합니다. 용량을 구매하세요.', need: (usedExcl + size) - u.quota, quota: u.quota, used: usedExcl });
            try {
                const { PutObjectCommand } = require('@aws-sdk/client-s3');
                const { getSignedUrl } = require('@aws-sdk/s3-request-presigner');
                const key = _mirrorKey(name, rpath);
                getSignedUrl(_r2.client, new PutObjectCommand({ Bucket: _r2.bucket, Key: key, ContentType: mime }), { expiresIn: 3600 })
                    .then(url => res.json({ url, key })).catch(err => res.status(500).json({ error: err.message }));
            } catch (err) { res.status(500).json({ error: err.message }); }
        });
    });
});
app.post('/api/mirror/commit', (req, res) => {
    const name = requireUser(req, res); if (!name) return;
    if (!allowMirrorWrite(req, res)) return;
    const rpath = String(req.body.rpath || ''); const key = String(req.body.key || '');
    const size = Math.max(0, Math.floor(Number(req.body.size) || 0)); const mime = String(req.body.mime || ''); const mtime = Math.floor(Number(req.body.mtime) || Date.now());
    if (!rpath || key !== _mirrorKey(name, rpath)) return res.status(400).json({ error: '잘못된 요청' });
    db.run(`INSERT INTO mirror_files (userName, rpath, key, size, mime, mtime) VALUES (?,?,?,?,?,?) ON CONFLICT(userName, rpath) DO UPDATE SET key=?, size=?, mime=?, mtime=?`,
        [name, rpath, key, size, mime, mtime, key, size, mime, mtime], (e) => {
            if (e) return res.status(500).json({ error: e.message });
            db.run(`DELETE FROM mirror_excludes WHERE userName=? AND rpath=?`, [name, rpath], () => {});   // 명시적 재업로드 → 제외 해제
            _mirrorUsage(name, (e2, u) => res.json({ ok: true, used: u ? u.used : 0, quota: u ? u.quota : 0 }));
        });
});
app.get('/api/mirror/list', (req, res) => {
    const name = requireUser(req, res); if (!name) return;
    db.all(`SELECT rpath, key, size, mime, mtime FROM mirror_files WHERE userName = ? ORDER BY mtime DESC`, [name], (e, rows) => {
        if (e) return res.status(500).json({ error: e.message });
        res.json({ items: rows || [] });
    });
});
// ☁️🤲 공유받은 클라우드 파일을 '내 클라우드'로 복사(서버측 R2 copy — 클라이언트 파일IO 없음). 내 용량 차감·영구 보관. token(게스트공유) 또는 {owner,rpath}.
app.post('/api/mirror/claim', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    if (!_r2) return res.status(400).json({ error: 'R2 미설정' });
    const token = String(req.body.token || '');
    const rpathIn = String(req.body.rpath || ''); const ownerIn = String(req.body.owner || '');
    const _resolveSrc = (cb) => {
        if (token) return db.get(`SELECT rpath, mirrorOwner, fileName FROM guest_shares WHERE token=?`, [token], (e, r) => {
            if (e || !r || !r.rpath || !r.mirrorOwner) return cb(null);
            cb({ owner: r.mirrorOwner, rpath: r.rpath, fileName: r.fileName });
        });
        if (rpathIn && ownerIn) return cb({ owner: ownerIn, rpath: rpathIn, fileName: String(rpathIn).split('/').pop() });
        cb(null);
    };
    _resolveSrc((srcRef) => {
        if (!srcRef) return res.status(404).json({ error: '클라우드 공유 원본을 찾을 수 없습니다(2주 만료되었거나 클라우드 공유가 아님).' });
        db.get(`SELECT key, size, mime FROM mirror_files WHERE userName=? AND rpath=?`, [srcRef.owner, srcRef.rpath], (e2, src) => {
            if (e2 || !src) return res.status(404).json({ error: '원본 파일이 클라우드에 없습니다.' });
            _mirrorUsage(me, (qe, u) => {
                const used = (u && Number(u.used)) || 0; const quota = (u && Number(u.quota)) || CLOUD_FREE_BYTES;
                if (used + (Number(src.size) || 0) > quota) return res.status(402).json({ error: '내 클라우드 용량이 부족합니다. 용량을 추가해 주세요.' });
                const base = String(srcRef.fileName || 'file').replace(/[\\/:*?"<>|]/g, '_');
                const ext = (base.match(/\.[^.]+$/) || [''])[0];
                const myRpath = 'shared/' + base;
                const newKey = 'claim/' + me.replace(/[^\w.-]+/g, '_') + '/' + Date.now() + '_' + crypto.randomBytes(5).toString('hex') + ext;
                try {
                    const { CopyObjectCommand } = require('@aws-sdk/client-s3');
                    _r2.client.send(new CopyObjectCommand({ Bucket: _r2.bucket, CopySource: _r2.bucket + '/' + src.key, Key: newKey }))
                        .then(() => {
                            db.run(`INSERT INTO mirror_files (userName, rpath, key, size, mime, mtime) VALUES (?,?,?,?,?,?) ON CONFLICT(userName, rpath) DO UPDATE SET key=excluded.key, size=excluded.size, mime=excluded.mime, mtime=excluded.mtime`,
                                [me, myRpath, newKey, src.size || 0, src.mime || '', Date.now()], (ie) => {
                                    if (ie) return res.status(500).json({ error: ie.message });
                                    res.json({ ok: true, rpath: myRpath, size: src.size || 0 });
                                });
                        })
                        .catch(err => res.status(500).json({ error: '복사 실패: ' + ((err && err.message) || err) }));
                } catch (err) { res.status(500).json({ error: '복사 오류' }); }
            });
        });
    });
});
// ☁️🤝 클라우드 공유 = 소유자 파일에 대한 "기간제(14일) 접근 권한" 부여(복사 아님, 받는 사람 용량 차감 없음).
//    받는 사람은 만료일까지 열람·다운로드만 가능. 원본은 소유자 것이며, 소유자가 삭제하면 권한도 사라짐. (대화방/공유에서 호출)
app.post('/api/mirror/share-to', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    if (!_r2) return res.status(400).json({ error: 'R2 미설정' });
    const rpath = String(req.body.rpath || ''); const to = String(req.body.to || '').trim();
    if (!rpath || !to) return res.status(400).json({ error: 'rpath·to 필요' });
    if (to === me) return res.status(400).json({ error: '본인에게는 공유할 수 없습니다.' });
    db.get(`SELECT rpath, key, size, mime, mtime FROM mirror_files WHERE userName=? AND rpath=?`, [me, rpath], (e, src) => {
        if (e) return res.status(500).json({ error: e.message });
        if (!src) return res.status(404).json({ error: '클라우드에 없는 파일입니다.' });
        db.get(`SELECT name FROM users WHERE name=?`, [to], (e2, u) => {
            if (!u) return res.status(404).json({ error: '받는 회원을 찾을 수 없습니다.' });
            const base = String(rpath).split('/').pop();
            const now = Date.now(); const expireAt = now + CLOUD_SHARE_DAYS * 86400000;
            // 권한 레코드만 생성/갱신(재공유 시 기간 연장). 복사·용량차감 없음.
            db.run(`INSERT INTO mirror_shares (owner, rpath, key, size, mime, name, toUser, createdAt, expireAt) VALUES (?,?,?,?,?,?,?,?,?)
                    ON CONFLICT(owner, rpath, toUser) DO UPDATE SET key=excluded.key, size=excluded.size, mime=excluded.mime, name=excluded.name, expireAt=excluded.expireAt`,
                [me, rpath, src.key, src.size || 0, src.mime || '', base, to, now, expireAt], (ie) => {
                    if (ie) return res.status(500).json({ error: ie.message });
                    try { io.to('user:' + to).emit('cloud_shared', { from: me, name: base, expireAt, days: CLOUD_SHARE_DAYS }); } catch (_) {}
                    res.json({ ok: true, to, name: base, expireAt, days: CLOUD_SHARE_DAYS });
                });
        });
    });
});
// ☁️🤝 받은 공유 목록 — 아직 유효한(만료 전) 권한만. 만료분은 지연 정리.
app.get('/api/mirror/shared-with-me', (req, res) => {
    const name = requireUser(req, res); if (!name) return;
    const now = Date.now();
    db.run(`DELETE FROM mirror_shares WHERE expireAt <= ?`, [now], () => {
        db.all(`SELECT id, owner, name, size, mime, createdAt, expireAt FROM mirror_shares WHERE toUser=? AND expireAt>? ORDER BY createdAt DESC`, [name, now], (e, rows) => {
            if (e) return res.status(500).json({ error: e.message });
            res.json({ items: (rows || []).map(r => Object.assign({}, r, { daysLeft: Math.max(0, Math.ceil((r.expireAt - now) / 86400000)) })) });
        });
    });
});
// ☁️🤝 받은 공유 파일 다운로드 URL — 권한(만료 전·본인 대상) 확인 후 소유자 키로 프리사인.
app.post('/api/mirror/shared-download-url', (req, res) => {
    const name = requireUser(req, res); if (!name) return;
    if (!_r2) return res.status(400).json({ error: 'R2 미설정' });
    const id = Math.floor(Number(req.body.id) || 0);
    db.get(`SELECT key, mime, expireAt FROM mirror_shares WHERE id=? AND toUser=?`, [id, name], (e, row) => {
        if (e || !row) return res.status(404).json({ error: '없는 공유' });
        if (row.expireAt <= Date.now()) return res.status(410).json({ error: '공유 기간이 만료되었습니다.', expired: true });
        try {
            const { GetObjectCommand } = require('@aws-sdk/client-s3');
            const { getSignedUrl } = require('@aws-sdk/s3-request-presigner');
            getSignedUrl(_r2.client, new GetObjectCommand({ Bucket: _r2.bucket, Key: row.key }), { expiresIn: 3600 })
                .then(url => res.json({ url, mime: row.mime })).catch(err => res.status(500).json({ error: err.message }));
        } catch (err) { res.status(500).json({ error: err.message }); }
    });
});
// ☁️🤝 받은 공유를 내 목록에서 제거(소유자 원본은 그대로). 또는 소유자가 특정 대상 공유 회수.
app.post('/api/mirror/shared-remove', (req, res) => {
    const name = requireUser(req, res); if (!name) return;
    const id = Math.floor(Number(req.body.id) || 0);
    db.run(`DELETE FROM mirror_shares WHERE id=? AND (toUser=? OR owner=?)`, [id, name, name], (e) => {
        if (e) return res.status(500).json({ error: e.message });
        res.json({ ok: true });
    });
});
app.post('/api/mirror/download-url', (req, res) => {
    const name = requireUser(req, res); if (!name) return;
    if (!_r2) return res.status(400).json({ error: 'R2 미설정' });
    const rpath = String(req.body.rpath || '');
    db.get(`SELECT key, mime FROM mirror_files WHERE userName = ? AND rpath = ?`, [name, rpath], (e, row) => {
        if (e || !row) return res.status(404).json({ error: '없는 파일' });
        try {
            const { GetObjectCommand } = require('@aws-sdk/client-s3');
            const { getSignedUrl } = require('@aws-sdk/s3-request-presigner');
            getSignedUrl(_r2.client, new GetObjectCommand({ Bucket: _r2.bucket, Key: row.key }), { expiresIn: 3600 })
                .then(url => res.json({ url, mime: row.mime })).catch(err => res.status(500).json({ error: err.message }));
        } catch (err) { res.status(500).json({ error: err.message }); }
    });
});
// ☁️ 내가 제외(삭제)한 rpath 목록 — 자동미러 재업로드 방지용. {rpath: at}
app.get('/api/mirror/excludes', (req, res) => {
    const name = requireUser(req, res); if (!name) return;
    db.all(`SELECT rpath, at FROM mirror_excludes WHERE userName=?`, [name], (e, rows) => {
        if (e) return res.status(500).json({ error: e.message });
        const m = {}; (rows || []).forEach(r => { m[r.rpath] = r.at || 0; });
        res.json({ excludes: m });
    });
});
app.post('/api/mirror/delete', (req, res) => {
    const name = requireUser(req, res); if (!name) return;
    const rpath = String(req.body.rpath || '');
    db.get(`SELECT key FROM mirror_files WHERE userName = ? AND rpath = ?`, [name, rpath], (e, row) => {
        // 로컬에 남아있어도 자동미러가 다시 올리지 않도록 제외 등록(이후 수정되면 재백업). + 이 파일에 걸린 공유 권한 회수.
        db.run(`INSERT INTO mirror_excludes (userName, rpath, at) VALUES (?,?,?) ON CONFLICT(userName, rpath) DO UPDATE SET at=excluded.at`, [name, rpath, Date.now()], () => {});
        db.run(`DELETE FROM mirror_shares WHERE owner=? AND rpath=?`, [name, rpath], () => {});
        if (!row) return res.json({ ok: true });
        db.run(`DELETE FROM mirror_files WHERE userName = ? AND rpath = ?`, [name, rpath], () => {
            if (_r2) { try { const { DeleteObjectCommand } = require('@aws-sdk/client-s3'); _r2.client.send(new DeleteObjectCommand({ Bucket: _r2.bucket, Key: row.key })).catch(() => {}); } catch (_) {} }
            res.json({ ok: true });
        });
    });
});

// ===================== 🧑‍⚕️ [PMS] 환자 통합 인덱스 =====================
// 클라이언트가 로컬 폴더의 DICOM 헤더를 파싱해 보낸 환자별 파일 목록을 병합 저장 → 어느 기기·주문화면에서든 환자 검색.
function _pmsRecalc(owner, keys, cb) {
    const list = Array.from(new Set((keys || []).filter(Boolean)));
    if (!list.length) return cb && cb();
    let done = 0;
    list.forEach(k => {
        db.get(`SELECT COUNT(*) c, GROUP_CONCAT(DISTINCT modality) mods, MAX(studyDate) ls FROM pms_files WHERE owner=? AND patientKey=?`, [owner, k], (e, r) => {
            const c = (r && r.c) || 0;
            const mods = (r && r.mods) ? r.mods.split(',').filter(Boolean).join(',') : '';
            // 빈 카드도 삭제하지 않는다(수동 생성 환자·파일 없는 환자 유지). 삭제는 명시적 DELETE로만.
            db.run(`UPDATE pms_patients SET fileCount=?, modalities=?, lastStudy=?, updatedAt=? WHERE owner=? AND patientKey=?`, [c, mods, (r && r.ls) || '', Date.now(), owner, k], () => { if (++done === list.length) cb && cb(); });
        });
    });
}
app.post('/api/pms/sync', (req, res) => {
    const owner = requireUser(req, res); if (!owner) return;
    const patients = Array.isArray(req.body.patients) ? req.body.patients : [];
    if (!patients.length) return res.json({ ok: true, patients: 0, files: 0 });
    const keys = []; let fileN = 0;
    db.serialize(() => {
        patients.forEach(p => {
            const key = String(p.patientKey || '').trim(); if (!key) return; keys.push(key);
            db.run(`INSERT INTO pms_patients (owner, patientKey, patientId, name, dob, sex, modalities, fileCount, lastStudy, updatedAt) VALUES (?,?,?,?,?,?,?,0,?,?)
                    ON CONFLICT(owner, patientKey) DO UPDATE SET patientId=excluded.patientId, name=excluded.name, dob=excluded.dob, sex=excluded.sex, updatedAt=excluded.updatedAt`,
                [owner, key, String(p.patientId || ''), String(p.name || ''), String(p.dob || ''), String(p.sex || ''), '', String(p.lastStudy || ''), Date.now()], () => {});
            (Array.isArray(p.files) ? p.files : []).forEach(f => {
                const rpath = String(f.rpath || ''); const rootId = String(f.rootId || ''); if (!rpath || !rootId) return; fileN++;
                db.run(`INSERT INTO pms_files (owner, patientKey, rootId, rootName, rpath, fname, modality, studyDate, mtime, source) VALUES (?,?,?,?,?,?,?,?,?,?)
                        ON CONFLICT(owner, rootId, rpath) DO UPDATE SET patientKey=excluded.patientKey, rootName=excluded.rootName, fname=excluded.fname, modality=excluded.modality, studyDate=excluded.studyDate, mtime=excluded.mtime, source=excluded.source`,
                    [owner, key, rootId, String(f.rootName || ''), rpath, String(f.fname || ''), String(f.modality || ''), String(f.studyDate || ''), Math.floor(Number(f.mtime) || 0), String(f.source || 'dicom')], () => {});
            });
        });
        _pmsRecalc(owner, keys, () => res.json({ ok: true, patients: keys.length, files: fileN }));
    });
});
app.get('/api/pms/patients', (req, res) => {
    const owner = requireUser(req, res); if (!owner) return;
    const q = String(req.query.q || '').trim().toLowerCase();
    db.all(`SELECT patientKey, patientId, name, dob, sex, modalities, fileCount, lastStudy FROM pms_patients WHERE owner=? ORDER BY (lastStudy IS NULL), lastStudy DESC, name`, [owner], (e, rows) => {
        if (e) return res.status(500).json({ error: e.message });
        let items = rows || [];
        if (q) items = items.filter(r => [r.name, r.patientId, r.dob].some(v => String(v || '').toLowerCase().includes(q)));
        res.json({ items });
    });
});
app.get('/api/pms/patients/:key/files', (req, res) => {
    const owner = requireUser(req, res); if (!owner) return;
    const key = String(req.params.key || '');
    // ☁️ mirror_files(클라우드)와 LEFT JOIN → 각 파일의 cloud 여부/크기/타입을 함께 반환(클라우드 전용 파일도 표시·첨부 가능)
    db.all(`SELECT pf.rootId AS rootId, pf.rootName AS rootName, pf.rpath AS rpath, pf.fname AS fname, pf.modality AS modality, pf.studyDate AS studyDate, pf.mtime AS mtime, pf.source AS source,
                   (mf.rpath IS NOT NULL) AS cloud, mf.size AS cloudSize, mf.mime AS cloudMime
            FROM pms_files pf LEFT JOIN mirror_files mf ON mf.userName=pf.owner AND (mf.rpath = pf.rootId || '/' || pf.rpath OR mf.rpath = pf.rpath)
            WHERE pf.owner=? AND pf.patientKey=? ORDER BY (pf.studyDate IS NULL), pf.studyDate DESC, pf.mtime DESC`, [owner, key], (e, rows) => {
        if (e) return res.status(500).json({ error: e.message });
        const files = (rows || []).map(r => ({ rootId: r.rootId, rootName: r.rootName, rpath: r.rpath, fname: r.fname, modality: r.modality, studyDate: r.studyDate, mtime: r.mtime, source: r.source, cloud: !!r.cloud, size: r.cloudSize || 0, mime: r.cloudMime || '' }));
        db.get(`SELECT patientKey, patientId, name, dob, sex, modalities, fileCount, lastStudy FROM pms_patients WHERE owner=? AND patientKey=?`, [owner, key], (e2, card) => {
            res.json({ card: card || null, files });
        });
    });
});
// 🧑‍⚕️ 전체 파일 색인(클라우드 카드 DICOM 환자정보 교차참조용) — pms_files ⋈ pms_patients 일괄 반환(읽기전용)
app.get('/api/pms/allfiles', (req, res) => {
    const owner = requireUser(req, res); if (!owner) return;
    db.all(`SELECT pf.rootId AS rootId, pf.rpath AS rpath, pf.modality AS modality, pf.studyDate AS studyDate,
                   pp.name AS name, pp.patientId AS patientId, pp.dob AS dob, pp.sex AS sex
            FROM pms_files pf JOIN pms_patients pp ON pp.owner=pf.owner AND pp.patientKey=pf.patientKey
            WHERE pf.owner=?`, [owner], (e, rows) => {
        if (e) return res.status(500).json({ error: e.message });
        res.json({ items: rows || [] });
    });
});
// 📎 수동 귀속 — 특정 파일을 특정 환자 카드에 연결(비-DICOM/추가 파일). 4단계.
app.post('/api/pms/assign', (req, res) => {
    const owner = requireUser(req, res); if (!owner) return;
    const key = String(req.body.patientKey || '').trim(); const f = req.body.file || {};
    const rpath = String(f.rpath || ''); const rootId = String(f.rootId || '');
    if (!key || !rpath || !rootId) return res.status(400).json({ error: 'patientKey·file(rootId,rpath) 필요' });
    db.get(`SELECT patientKey FROM pms_patients WHERE owner=? AND patientKey=?`, [owner, key], (e, card) => {
        if (!card) return res.status(404).json({ error: '환자 카드를 찾을 수 없습니다.' });
        db.get(`SELECT patientKey FROM pms_files WHERE owner=? AND rootId=? AND rpath=?`, [owner, rootId, rpath], (e0, prev) => {
            db.run(`INSERT INTO pms_files (owner, patientKey, rootId, rootName, rpath, fname, modality, studyDate, mtime, source) VALUES (?,?,?,?,?,?,?,?,?, 'manual')
                    ON CONFLICT(owner, rootId, rpath) DO UPDATE SET patientKey=excluded.patientKey, source='manual'`,
                [owner, key, rootId, String(f.rootName || ''), rpath, String(f.fname || ''), String(f.modality || ''), String(f.studyDate || ''), Math.floor(Number(f.mtime) || 0)], (ie) => {
                    if (ie) return res.status(500).json({ error: ie.message });
                    _pmsRecalc(owner, [key, prev && prev.patientKey].filter(Boolean), () => res.json({ ok: true }));   // 이전 환자도 집계 갱신(이전=이동)
                });
        });
    });
});
// 🧑‍⚕️ 환자 카드 수동 생성/수정 — DICOM 없이도 환자를 등록할 수 있다.
app.post('/api/pms/patient', (req, res) => {
    const owner = requireUser(req, res); if (!owner) return;
    const b = req.body || {};
    const pid = String(b.patientId || '').trim(), name = String(b.name || '').trim(), dob = String(b.dob || '').trim(), sex = String(b.sex || '').trim();
    if (!name && !pid) return res.status(400).json({ error: '이름 또는 환자ID가 필요합니다.' });
    let key = String(b.patientKey || '').trim();
    if (!key) key = pid ? pid : (name ? ('nb:' + name.toLowerCase().replace(/\s+/g, '') + '|' + dob) : ('man:' + crypto.randomBytes(5).toString('hex')));
    db.run(`INSERT INTO pms_patients (owner, patientKey, patientId, name, dob, sex, modalities, fileCount, lastStudy, updatedAt) VALUES (?,?,?,?,?,?, '', 0, '', ?)
            ON CONFLICT(owner, patientKey) DO UPDATE SET patientId=excluded.patientId, name=excluded.name, dob=excluded.dob, sex=excluded.sex, updatedAt=excluded.updatedAt`,
        [owner, key, pid, name, dob, sex, Date.now()], (e) => {
            if (e) return res.status(500).json({ error: e.message });
            _pmsRecalc(owner, [key], () => res.json({ ok: true, patientKey: key }));
        });
});
// 🧑‍⚕️ 환자 카드 삭제 — 카드 + 연결된 파일 링크 제거(원본 파일은 보존). DICOM 기반은 재스캔 시 다시 생길 수 있음.
app.post('/api/pms/patient/delete', (req, res) => {
    const owner = requireUser(req, res); if (!owner) return;
    const key = String(req.body.patientKey || '').trim(); if (!key) return res.status(400).json({ error: 'patientKey 필요' });
    db.run(`DELETE FROM pms_files WHERE owner=? AND patientKey=?`, [owner, key], () => {
        db.run(`DELETE FROM pms_patients WHERE owner=? AND patientKey=?`, [owner, key], (e) => {
            if (e) return res.status(500).json({ error: e.message });
            res.json({ ok: true });
        });
    });
});
// 📎 귀속 해제 — 수동 귀속 파일을 환자에서 떼어낸다(원본 보존). DICOM 자동귀속은 재스캔 시 유지됨.
app.post('/api/pms/detach', (req, res) => {
    const owner = requireUser(req, res); if (!owner) return;
    const rootId = String(req.body.rootId || ''), rpath = String(req.body.rpath || '');
    if (!rootId || !rpath) return res.status(400).json({ error: 'rootId·rpath 필요' });
    db.get(`SELECT patientKey, source FROM pms_files WHERE owner=? AND rootId=? AND rpath=?`, [owner, rootId, rpath], (e, row) => {
        if (!row) return res.json({ ok: true });
        if (row.source !== 'manual') return res.status(400).json({ error: 'DICOM 자동귀속 파일은 해제할 수 없습니다(수동 귀속만 해제 가능).' });
        db.run(`DELETE FROM pms_files WHERE owner=? AND rootId=? AND rpath=?`, [owner, rootId, rpath], (de) => {
            if (de) return res.status(500).json({ error: de.message });
            _pmsRecalc(owner, [row.patientKey], () => res.json({ ok: true }));
        });
    });
});

// 🗑 인덱스 행 제거 — 실제 파일을 물리 삭제한 뒤 호출(원본이 이미 없음). detach와 달리 source(dicom/manual) 무관하게 제거.
app.post('/api/pms/remove', (req, res) => {
    const owner = requireUser(req, res); if (!owner) return;
    const rootId = String(req.body.rootId || ''), rpath = String(req.body.rpath || '');
    if (!rootId || !rpath) return res.status(400).json({ error: 'rootId·rpath 필요' });
    db.get(`SELECT patientKey FROM pms_files WHERE owner=? AND rootId=? AND rpath=?`, [owner, rootId, rpath], (e, row) => {
        if (!row) return res.json({ ok: true });
        db.run(`DELETE FROM pms_files WHERE owner=? AND rootId=? AND rpath=?`, [owner, rootId, rpath], (de) => {
            if (de) return res.status(500).json({ error: de.message });
            _pmsRecalc(owner, [row.patientKey], () => res.json({ ok: true }));
        });
    });
});

// ===================== 🔗 비회원 외부 공유(QR + 웹링크) =====================
// Alpha K 미가입 고객에게 파일 전달: 회원이 링크 생성 → 메일/메신저로 QR+링크 전송 → 고객이 랜딩페이지에서 가입안내 + 공유폴더 다운로드.
app.post('/api/guestshare/create', (req, res) => {
    const owner = requireUser(req, res); if (!owner) return;
    const url = String(req.body.url || ''); const fileName = String(req.body.fileName || 'file');
    const mime = String(req.body.mime || 'application/octet-stream'); const size = Math.max(0, Math.floor(Number(req.body.size) || 0));
    const days = Math.min(90, Math.max(1, Math.floor(Number(req.body.days) || 14)));
    const rpath = String(req.body.rpath || '');   // ☁️ 지정 시: 접속 때마다 mirror_files에서 재프리사인(14일 안정 링크)
    if (!rpath && !/^https?:\/\//i.test(url)) return res.status(400).json({ error: '공개 URL 또는 클라우드 rpath가 필요합니다.' });
    const token = crypto.randomBytes(9).toString('base64url');
    const now = Date.now(); const expiresAt = now + days * 86400000;
    db.run(`INSERT INTO guest_shares (token, owner, fileName, url, mime, size, createdAt, expiresAt, downloads, rpath, mirrorOwner) VALUES (?,?,?,?,?,?,?,?,0,?,?)`,
        [token, owner, fileName, url, mime, size, now, expiresAt, rpath || null, rpath ? owner : null], function (e) {
            if (e) return res.status(500).json({ error: '저장 실패' });
            res.json({ ok: true, token, link: _shareBaseUrl(req) + '/s/' + token, expiresAt });
        });
});
app.get('/api/guestshare/:token', (req, res) => {
    db.get(`SELECT owner, fileName, mime, size, url, expiresAt FROM guest_shares WHERE token = ?`, [req.params.token], (e, row) => {
        if (e || !row) return res.status(404).json({ error: '없는 공유입니다.' });
        if (row.expiresAt && Date.now() > row.expiresAt) return res.json({ expired: true, fileName: row.fileName });
        // 발신자 프로필/브랜드(로고) 동봉 → 랜딩에서 신뢰감 있게 표시
        db.get(`SELECT profilePic, realname FROM users WHERE name = ?`, [row.owner], (e2, u) => {
            db.get(`SELECT name, logo FROM stores WHERE owner = ? ORDER BY rowid LIMIT 1`, [row.owner], (e3, st) => {
                res.json({
                    fileName: row.fileName, mime: row.mime, size: row.size, url: row.url, owner: row.owner, expiresAt: row.expiresAt,
                    ownerPic: (u && u.profilePic) || '', ownerReal: (u && u.realname) || '',
                    brand: (st && st.name) || '', brandLogo: (st && st.logo) || ''
                });
            });
        });
    });
});
app.get('/s/:token/dl', (req, res) => {
    db.get(`SELECT url, expiresAt, rpath, mirrorOwner FROM guest_shares WHERE token = ?`, [req.params.token], (e, row) => {
        if (e || !row) return res.status(404).send('없는 공유입니다.');
        if (row.expiresAt && Date.now() > row.expiresAt) return res.status(410).send('만료된 공유입니다.');
        db.run(`UPDATE guest_shares SET downloads = downloads + 1 WHERE token = ?`, [req.params.token]);
        // ☁️ 클라우드 파일 공유 → 접속 때마다 R2 재프리사인(프리사인 7일 상한을 우회해 14일 안정 링크)
        if (row.rpath && row.mirrorOwner && _r2) {
            return db.get(`SELECT key FROM mirror_files WHERE userName=? AND rpath=?`, [row.mirrorOwner, row.rpath], (e2, mf) => {
                if (e2 || !mf) return res.status(404).send('클라우드에서 파일을 찾을 수 없습니다.');
                try {
                    const { GetObjectCommand } = require('@aws-sdk/client-s3');
                    const { getSignedUrl } = require('@aws-sdk/s3-request-presigner');
                    getSignedUrl(_r2.client, new GetObjectCommand({ Bucket: _r2.bucket, Key: mf.key }), { expiresIn: 3600 })
                        .then(u => res.redirect(u)).catch(() => res.status(500).send('링크 생성 실패'));
                } catch (_) { res.status(500).send('링크 생성 실패'); }
            });
        }
        res.redirect(row.url);   // R2(Cloudflare) 직접 다운로드 — egress 무료
    });
});
// 로그인/가입한 사용자가 외부공유를 '수령' → 발신자와의 채팅방에 파일 메시지를 넣어 일반 채팅 전송과 동일한 흐름으로(수신 시 공유폴더 자동저장) 이어지게 함.
app.post('/api/guestshare/:token/claim', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    db.get(`SELECT owner, fileName, url, mime, size, expiresAt FROM guest_shares WHERE token = ?`, [req.params.token], (e, row) => {
        if (e || !row) return res.status(404).json({ error: '없는 공유입니다.' });
        if (row.expiresAt && Date.now() > row.expiresAt) return res.status(410).json({ error: '만료된 공유입니다.' });
        if (row.owner === me) return res.json({ ok: true, self: true });
        const roomId = 'room_msg_' + [row.owner, me].sort().join('_');
        const sizeKB = Math.round((row.size || 0) / 1024);
        const msg = '[FILE_ATTACH]' + row.fileName + '|' + sizeKB + '|' + (row.mime || '') + '|' + row.url;
        const date = new Date().toLocaleString('ko-KR');
        db.run(`INSERT OR IGNORE INTO friends (userName, friendName) VALUES (?, ?)`, [row.owner, me]);
        db.run(`INSERT OR IGNORE INTO friends (userName, friendName) VALUES (?, ?)`, [me, row.owner]);
        db.run(`INSERT INTO chats (roomId, sender, senderPic, message, date, created_at) VALUES (?,?,?,?,?,?)`, [roomId, row.owner, null, msg, date, new Date().toISOString()], function () {
            const payload = { roomId, sender: row.owner, message: msg, id: this.lastID, date };
            try { _emitToRoomUsers(roomId, 'receive_message', payload); } catch (_) {}
            db.run(`UPDATE guest_shares SET downloads = downloads + 1 WHERE token = ?`, [req.params.token]);
            res.json({ ok: true, roomId, owner: row.owner, fileName: row.fileName });
        });
    });
});
function _guestLandingHtml(token) {
    const t = JSON.stringify(String(token));
    return `<!doctype html><html lang="ko"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Alpha K 파일 받기</title><link rel="icon" href="/icon-192.png">
<style>
 :root{--bg:#f5f6f8;--card:#fff;--tx:#0f172a;--sub:#64748b;--pri:#2563eb;--line:#e8eaee}
 *{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--tx);font-family:'Pretendard',-apple-system,BlinkMacSystemFont,system-ui,'Malgun Gothic',sans-serif;-webkit-font-smoothing:antialiased}
 .wrap{max-width:480px;margin:0 auto;padding:24px 18px 48px}
 .brand{display:flex;align-items:center;gap:8px;font-weight:800;font-size:15px;color:var(--pri);margin-bottom:18px}
 .brand .dot{width:26px;height:26px;border-radius:8px;background:linear-gradient(135deg,#2563eb,#7c3aed);display:flex;align-items:center;justify-content:center;color:#fff;font-size:14px}
 .card{background:var(--card);border:1px solid var(--line);border-radius:18px;padding:22px;box-shadow:0 4px 24px rgba(15,23,42,.06)}
 .fileicon{width:64px;height:64px;border-radius:16px;background:#eef2ff;color:var(--pri);display:flex;align-items:center;justify-content:center;font-size:30px;margin-bottom:14px}
 .fn{font-size:18px;font-weight:800;word-break:break-all;line-height:1.35}
 .meta{font-size:13px;color:var(--sub);margin-top:4px}
 .sender{display:flex;align-items:center;gap:10px;margin-bottom:16px;padding-bottom:14px;border-bottom:1px solid var(--line)}
 .avatar{width:46px;height:46px;border-radius:50%;background:#eef2ff;flex:none;display:flex;align-items:center;justify-content:center;font-size:19px;color:var(--pri);font-weight:800;overflow:hidden}
 .avatar img{width:100%;height:100%;object-fit:cover}
 .sender .nm{font-weight:800;font-size:14px;line-height:1.3}
 .sender .br{font-size:12px;color:var(--sub);margin-top:1px}
 .prev{margin:16px 0;border-radius:14px;overflow:hidden;border:1px solid var(--line);max-height:300px;display:none;cursor:zoom-in;position:relative}
 .prev img{width:100%;display:block}
 .prev .zoom{position:absolute;right:8px;bottom:8px;background:rgba(15,23,42,.7);color:#fff;font-size:11px;padding:4px 8px;border-radius:8px}
 .lb{position:fixed;inset:0;background:rgba(0,0,0,.92);display:none;align-items:center;justify-content:center;z-index:100;padding:14px}
 .lb.show{display:flex}
 .lb img{max-width:100%;max-height:100%;border-radius:8px}
 .lb .x{position:absolute;top:14px;right:16px;color:#fff;font-size:30px;cursor:pointer;line-height:1}
 .btn{display:flex;align-items:center;justify-content:center;gap:8px;width:100%;padding:15px;border-radius:12px;font-weight:800;font-size:15px;cursor:pointer;border:none;margin-top:10px;text-decoration:none}
 .btn.p{background:var(--pri);color:#fff}.btn.o{background:#fff;color:var(--tx);border:1px solid #cbd5e1}
 .join{margin-top:22px;background:linear-gradient(135deg,#eef2ff,#faf5ff);border:1px solid #e5e7fb;border-radius:16px;padding:18px}
 .join h3{margin:0 0 6px;font-size:15px}.join p{margin:0 0 12px;font-size:13px;color:var(--sub);line-height:1.5}
 .exp{text-align:center;font-size:12px;color:#94a3b8;margin-top:18px}
 .err{text-align:center;padding:40px 10px;color:#64748b}
</style></head><body>
<div class="wrap">
 <div class="brand"><span class="dot">A</span> Alpha K</div>
 <div id="app" class="card"><div class="err">불러오는 중…</div></div>
 <div class="exp" id="exp"></div>
</div>
<div class="lb" id="lb"><span class="x">✕</span><img src="" alt=""></div>
<script>
 var TOKEN=${t};
 (function(){ var lb=document.getElementById('lb'); if(lb){ lb.addEventListener('click',function(e){ if(e.target===lb || e.target.className==='x') lb.classList.remove('show'); }); document.addEventListener('keydown',function(e){ if(e.key==='Escape') lb.classList.remove('show'); }); } })();
 function fmt(b){b=Number(b)||0;if(b>=1073741824)return (b/1073741824).toFixed(2)+'GB';if(b>=1048576)return (b/1048576).toFixed(1)+'MB';if(b>=1024)return (b/1024).toFixed(0)+'KB';return b+'B';}
 function esc(s){return String(s==null?'':s).replace(/[&<>"']/g,function(c){return{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});}
 (async function(){
   var app=document.getElementById('app');
   try{
     var r=await fetch('/api/guestshare/'+encodeURIComponent(TOKEN)); var d=await r.json();
     if(!r.ok || d.expired){ app.innerHTML='<div class="err"><div style="font-size:40px">⌛</div><b>'+(d.expired?'만료된 공유입니다.':'존재하지 않는 공유입니다.')+'</b><div style="margin-top:6px;font-size:13px">보낸 분께 다시 요청해 주세요.</div></div>'; return; }
     var isImg=/^image\\//.test(d.mime||'');
     var dl='/s/'+encodeURIComponent(TOKEN)+'/dl';
     var claimUrl='/?claim='+encodeURIComponent(TOKEN);
     var av=d.brandLogo||d.ownerPic||'';
     var avHtml=av?('<span class="avatar"><img src="'+esc(av)+'" alt=""></span>'):('<span class="avatar">'+esc((d.owner||'?').slice(0,1))+'</span>');
     var title=d.brand||d.owner||'보낸 사람';
     var sub=d.brand?('보낸 사람 · '+esc(d.owner||'')):(d.ownerReal?esc(d.ownerReal)+'님이 보냄':'회원이 보냄');
     app.innerHTML=
       '<div class="sender">'+avHtml+'<div><div class="nm">'+esc(title)+'</div><div class="br">'+sub+'</div></div></div>'
       +'<div class="fileicon">'+(isImg?'<svg width="38" height="38" viewBox="0 0 24 24" fill="none" stroke="#8a93a0" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="3" width="18" height="18" rx="2.5"/><circle cx="8.5" cy="8.5" r="1.6"/><path d="M21 15l-5-5L5 21"/></svg>':'<svg width="38" height="38" viewBox="0 0 24 24" fill="none" stroke="#8a93a0" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z"/><path d="M14 2v6h6"/></svg>')+'</div>'
       +'<div class="fn">'+esc(d.fileName)+'</div>'
       +'<div class="meta">'+fmt(d.size)+(isImg?' · 눌러서 크게 보기':'')+'</div>'
       +'<div class="prev" id="prev"'+(isImg?' style="display:block"':'')+'>'+(isImg?'<img src="'+esc(d.url)+'" alt=""><span class="zoom">크게 보기</span>':'')+'</div>'
       +'<a class="btn p" href="'+claimUrl+'">Alpha K에서 받기 (공유폴더 자동저장)</a>'
       +'<a class="btn o" href="'+dl+'">로그인 없이 바로 다운로드</a>'
       +'<div class="join"><h3>Alpha K로 받으면?</h3><p>가입/로그인하면 이 파일이 보낸 분과의 <b>채팅방으로 전달</b>되어 지정한 <b>공유폴더에 자동 저장</b>됩니다. 이후 채팅·대용량 전송·백업까지 그대로 쓸 수 있어요. "바로 다운로드"는 가입 없이 파일만 내려받습니다.</p></div>';
     if(isImg){ var pv=document.getElementById('prev'); if(pv) pv.onclick=function(){ var lb=document.getElementById('lb'); lb.querySelector('img').src=d.url; lb.classList.add('show'); }; }
     if(d.expiresAt){ document.getElementById('exp').textContent='이 링크는 '+new Date(d.expiresAt).toLocaleDateString('ko-KR')+'까지 유효합니다.'; }
   }catch(e){ app.innerHTML='<div class="err">불러오지 못했습니다. 잠시 후 다시 시도해 주세요.</div>'; }
 })();
</script></body></html>`;
}
app.get('/s/:token', (req, res) => { res.type('html').send(_guestLandingHtml(req.params.token)); });

// 🦷 [기공소] 기본 보철 품목/수가 시드(상점이 편집 가능). tab: general(일반보철·임플란트)/denture(덴처)/ortho(교정)
function _defaultRxItems() {
    return [
        { tab:'general', category:'임플란트', name:'Implant PFM Crown(직접인상)', price:60000, pontic:50000 },
        { tab:'general', category:'임플란트', name:'Implant PFM Crown(보험)+기성ABT/밀링&지그', price:90000, pontic:0 },
        { tab:'general', category:'임플란트', name:'Implant Full Zirconia Crown+커스텀 어버트먼트', price:90000, pontic:40000 },
        { tab:'general', category:'프렙', name:'PFM Crown', price:45000, pontic:40000 },
        { tab:'general', category:'프렙', name:'지르코니아 크라운', price:60000, pontic:50000 },
        { tab:'general', category:'프렙', name:'풀지르코니아 임플란트 크라운(전치)', price:70000, pontic:0 },
        { tab:'general', category:'프렙', name:'골드크라운(A type)', price:25000, pontic:20000 },
        { tab:'general', category:'프렙', name:'인레이/온레이(골드)', price:25000, pontic:0 },
        { tab:'general', category:'프렙', name:'세라믹 인레이/온레이', price:35000, pontic:0 },
        { tab:'general', category:'프렙', name:'라미네이트', price:60000, pontic:0 },
        { tab:'general', category:'기타', name:'서지컬 가이드', price:500000, pontic:0 },
        { tab:'general', category:'기타', name:'임시치아(템포러리)', price:5000, pontic:0 },
        { tab:'general', category:'기타', name:'커스텀 어버트먼트', price:40000, pontic:0 },
        { tab:'denture', category:'덴처', name:'레진 총의치(Full Denture)', price:250000, pontic:0 },
        { tab:'denture', category:'덴처', name:'메탈 부분의치(Metal Partial Denture)', price:300000, pontic:0 },
        { tab:'denture', category:'덴처', name:'클래스프(Clasp) 추가', price:20000, pontic:0 },
        { tab:'denture', category:'덴처', name:'릴라인(Reline)', price:50000, pontic:0 },
        { tab:'denture', category:'덴처', name:'리베이스(Rebase)', price:70000, pontic:0 },
        { tab:'denture', category:'덴처', name:'의치 수리(Repair)', price:30000, pontic:0 },
        { tab:'ortho', category:'교정', name:'투명교정 장치(1단계)', price:50000, pontic:0 },
        { tab:'ortho', category:'교정', name:'투명 리테이너', price:30000, pontic:0 },
        { tab:'ortho', category:'교정', name:'하와이안 리테이너', price:35000, pontic:0 },
        { tab:'ortho', category:'교정', name:'확장장치(Expansion)', price:80000, pontic:0 },
        { tab:'ortho', category:'교정', name:'리테이너 수리', price:20000, pontic:0 }
    ];
}
app.post('/api/store/create', (req, res) => {
    db.get(`SELECT id FROM stores WHERE name = ?`, [req.body.name], (err, row) => {
        if (row) return res.status(400).json({ error: "이미 존재하는 명칭의 상점입니다." });
      // 🏪 1계정 1상점 정책 — 관리자 제외. 이미 상점을 보유하면 추가 개설 불가.
      db.get(`SELECT COUNT(*) AS c FROM stores WHERE owner = ?`, [req.body.owner], (ce, cnt) => {
        if (!ce && cnt && cnt.c > 0 && !isAdminName(req.body.owner)) {
            return res.status(409).json({ error: '한 계정당 상점은 1개만 개설할 수 있습니다. 기존 상점을 수정하거나 폐쇄 후 다시 만들어 주세요.', already: true });
        }
        const category = req.body.category || 'general';
        const bizType = req.body.bizType === 'individual' ? 'individual' : 'business';
        const bizNo = String(req.body.bizNo || '').replace(/\D/g, '');
        const storeId = 'STR_' + Date.now();
        // 🦷 기공소: 취급 품목/수가 시드(요청 body의 rxItems가 있으면 사용, 없으면 기본 시드)
        const isLab = (category === 'dental_lab');
        let rxItems = null;
        if (isLab) { try { const raw = Array.isArray(req.body.rxItems) && req.body.rxItems.length ? req.body.rxItems : _defaultRxItems(); rxItems = raw.map(it => ({ tab:String(it.tab||'general'), category:String(it.category||''), name:String(it.name||''), price:_n(it.price), pontic:_n(it.pontic), pub:(it.pub===undefined?true:!!it.pub) })).filter(x => x.name); if (!rxItems.length) rxItems = _defaultRxItems(); } catch (_) { rxItems = _defaultRxItems(); } }
        // 🏥 거래 치과 정보(홍보용) — 화이트리스트 필드만 정제 저장
        let clinics = null;
        if (isLab && Array.isArray(req.body.clinics) && req.body.clinics.length) {
            clinics = req.body.clinics.slice(0, 500).map(c => ({
                name: String((c && c.name) || '').slice(0, 100), ceo: String((c && c.ceo) || '').slice(0, 60),
                phone: String((c && c.phone) || '').slice(0, 40), addr: String((c && c.addr) || '').slice(0, 200),
                email: String((c && c.email) || '').slice(0, 120)
            })).filter(c => c.name || c.ceo || c.phone || c.addr);
        }
        // 🦷 기공소는 거래처(거래 치과)가 최소 1곳 등록돼야 상점을 만들 수 있다.
        //    빈 칸만 채운 항목은 위 filter 에서 걸러지므로, 정제 후 개수로 판단한다. 다른 카테고리는 해당 없음.
        if (isLab && (!clinics || !clinics.length)) {
            return res.status(400).json({ error: '기공소 상점은 거래처(거래 치과)를 1곳 이상 등록해야 개설할 수 있습니다.', needClinics: true });
        }
        db.run(`INSERT INTO stores (id, name, owner, logo, status, background, description, category, bizType, bizNo, rx_items, partner_clinics) VALUES (?, ?, ?, ?, 'active', ?, ?, ?, ?, ?, ?, ?)`,
            [storeId, req.body.name, req.body.owner, req.body.logo, req.body.background || '', req.body.description || '', category, bizType, bizNo, rxItems ? JSON.stringify(rxItems) : null, clinics ? JSON.stringify(clinics) : null],
            () => {
                // 🦷 기공소 상점: '의뢰서 작성' 기본 상품 자동 등록(가격 미정=0, rx_form=1). 별도 주문서 없이 간편/상세 의뢰서로 주문.
                if (isLab) {
                    db.run(`INSERT INTO products (id, storeId, type, name, description, price_stream, price_original, seller, rx_form) VALUES (?, ?, 'html_enc', ?, ?, 0, 0, ?, 1)`,
                        ['PRD_' + Date.now(), storeId, '의뢰서 작성 (간편/상세)', '치과 기공 의뢰서를 작성하여 주문합니다. 상세 의뢰서는 취급 품목 수가로 금액이 자동 산정됩니다.', req.body.owner], () => {});
                }
                // 🏥 거래처로 등록해 둔 곳 중 이미 가입한 회원이 있으면 자동으로 친구 연결
                try { _autoFriendFromClinics(req.body.owner, clinics || [], function () {}); } catch (_) {}
                res.json({ success: true, storeId });
            });
      });
    });
});

// 🏥 상점 소유자(또는 관리자): 거래 치과 정보 조회
app.get('/api/store/:id/clinics', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    db.get(`SELECT owner, partner_clinics FROM stores WHERE id = ?`, [req.params.id], (e, row) => {
        if (e || !row) return res.status(404).json({ error: '상점이 존재하지 않습니다.' });
        if (row.owner !== me && !isAdminName(me)) return res.status(403).json({ error: '본인 상점만 조회할 수 있습니다.' });
        let clinics = []; try { clinics = JSON.parse(row.partner_clinics || '[]') || []; } catch (_) {}
        res.json({ clinics });
    });
});
// 🏥 상점 소유자(또는 관리자): 거래 치과 정보 저장(전체 교체)
app.post('/api/store/:id/clinics', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    db.get(`SELECT owner, category FROM stores WHERE id = ?`, [req.params.id], (e, row) => {
        if (e || !row) return res.status(404).json({ error: '상점이 존재하지 않습니다.' });
        if (row.owner !== me && !isAdminName(me)) return res.status(403).json({ error: '본인 상점만 수정할 수 있습니다.' });
        let clinics = [];
        if (Array.isArray(req.body.clinics)) clinics = req.body.clinics.slice(0, 500).map(c => ({
            name: String((c && c.name) || '').slice(0, 100), ceo: String((c && c.ceo) || '').slice(0, 60),
            phone: String((c && c.phone) || '').slice(0, 40), addr: String((c && c.addr) || '').slice(0, 200),
            email: String((c && c.email) || '').slice(0, 120)
        })).filter(c => c.name || c.ceo || c.phone || c.addr);
        // 🦷 기공소 상점은 거래처가 최소 1곳 유지돼야 한다(상점 개설 조건과 동일한 규칙).
        //    빈 칸만 남긴 항목은 위 filter 에서 걸러지므로 정제 후 개수로 판단한다.
        if (row.category === 'dental_lab' && !clinics.length) {
            return res.status(400).json({ error: '기공소 상점은 거래처(거래 치과)를 최소 1곳 유지해야 합니다. 거래처를 모두 비울 수 없습니다.', needClinics: true });
        }
        try { _autoFriendFromClinics(row && row.owner, clinics, function () {}); } catch (_) {}
        db.run(`UPDATE stores SET partner_clinics = ? WHERE id = ?`, [clinics.length ? JSON.stringify(clinics) : null, req.params.id], (ue) => {
            if (ue) return res.status(500).json({ error: ue.message });
            res.json({ ok: true, count: clinics.length });
        });
    });
});

// 🏥 [관리자] 기공소 상점의 거래 치과 정보 열람(홍보용). 관리자 전용.
// 🎯 [관리자] 가망 고객 정보 — 회원가입/상점개설 시 입력한 거래처(치과·기공소)를 신규 가입 권유 대상으로 집계.
//   출처: users.partner_clinics(가입 시 입력, 치과·기공소 양방향) + stores.partner_clinics(기공소 상점). 전화번호로 이미 가입한 회원인지 표시.
app.get('/api/admin/partner-clinics', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const norm = p => String(p || '').replace(/[^0-9]/g, '');
    const typeLabel = t => ({ dental_lab: '기공소', dental_clinic: '치과' }[t] || '');
    db.all(`SELECT name, IFNULL(business_type,'individual') business_type, phone, partner_clinics FROM users WHERE partner_clinics IS NOT NULL AND partner_clinics != ''`, [], (e1, urows) => {
        if (e1) return res.status(500).json({ error: e1.message });
        db.all(`SELECT id, name AS storeName, owner, partner_clinics FROM stores WHERE category='dental_lab' AND partner_clinics IS NOT NULL AND partner_clinics != ''`, [], (e2, srows) => {
            if (e2) return res.status(500).json({ error: e2.message });
            db.all(`SELECT phone FROM users`, [], (e3, allUsers) => {
                if (e3) return res.status(500).json({ error: e3.message });
                const memberPhones = new Set();
                (allUsers || []).forEach(u => { const n = norm(u.phone); if (n) memberPhones.add(n); });
                const prospects = []; const seen = new Set();
                const push = (c, byMember, byType, targetLabel) => {
                    if (!c || typeof c !== 'object') c = { name: String(c || '') };
                    const name = String(c.name || '').trim(), phone = String(c.phone || '').trim();
                    if (!name && !phone) return;
                    const key = (name + '|' + norm(phone)).toLowerCase();
                    if (seen.has(key)) return; seen.add(key);
                    prospects.push({
                        name, ceo: String(c.ceo || '').trim(), phone, addr: String(c.addr || '').trim(),
                        byMember: byMember || '', byType: byType || '', targetLabel: targetLabel || '',
                        alreadyMember: phone ? memberPhones.has(norm(phone)) : false
                    });
                };
                (urows || []).forEach(u => {
                    let arr = []; try { arr = JSON.parse(u.partner_clinics) || []; } catch (_) {}
                    // 기공소가 등록 → 가망=치과 / 치과가 등록 → 가망=기공소
                    const target = u.business_type === 'dental_lab' ? '치과' : (u.business_type === 'dental_clinic' ? '기공소' : '가망고객');
                    arr.forEach(c => push(c, u.name, typeLabel(u.business_type), target));
                });
                (srows || []).forEach(s => {
                    let arr = []; try { arr = JSON.parse(s.partner_clinics) || []; } catch (_) {}
                    arr.forEach(c => push(c, s.owner, '기공소', '치과'));
                });
                const notMember = prospects.filter(p => !p.alreadyMember).length;
                res.json({ prospects, total: prospects.length, notMember });
            });
        });
    });
});

// 🚀 상점 배경/소개/카테고리 업데이트
app.post('/api/store/update', (req, res) => {
    const me = requireUser(req, res); if (!me) return;   // ★신원=토큰(본문 owner 무시)
    db.get(`SELECT owner, category, partner_clinics FROM stores WHERE id = ?`, [req.body.id], (err, row) => {
        if(!row) return res.status(404).json({ error: "상점이 존재하지 않습니다." });
        if(row.owner !== me && !isAdminName(me)) return res.status(403).json({ error: "본인 상점만 수정 가능합니다." });
        // 🦷 거래처 0건인 상점을 기공소로 바꿔 개설 조건을 우회하는 것을 막는다.
        if (req.body.category === 'dental_lab' && row.category !== 'dental_lab') {
            let cur = []; try { cur = JSON.parse(row.partner_clinics || '[]') || []; } catch (_) { cur = []; }
            if (!cur.length) return res.status(400).json({ error: '기공소로 전환하려면 거래처(거래 치과)를 1곳 이상 먼저 등록해야 합니다.', needClinics: true });
        }
        const fields = []; const values = [];
        if(req.body.background !== undefined) { fields.push('background = ?'); values.push(req.body.background); }
        if(req.body.description !== undefined) { fields.push('description = ?'); values.push(req.body.description); }
        if(req.body.logo !== undefined && req.body.logo) { fields.push('logo = ?'); values.push(req.body.logo); }
        if(req.body.category !== undefined) { fields.push('category = ?'); values.push(req.body.category); }
        // 🧾 브랜드 편집: 상호(name)·구분(bizType)·번호(bizNo)도 수정 가능
        if(req.body.name !== undefined && String(req.body.name).trim()) { fields.push('name = ?'); values.push(String(req.body.name).trim()); }
        if(req.body.bizType !== undefined) { fields.push('bizType = ?'); values.push(req.body.bizType === 'individual' ? 'individual' : 'business'); }
        if(req.body.bizNo !== undefined) { fields.push('bizNo = ?'); values.push(String(req.body.bizNo || '').replace(/\D/g, '')); }
        if(fields.length === 0) return res.json({ success: true });
        values.push(req.body.id);
        db.run(`UPDATE stores SET ${fields.join(', ')} WHERE id = ?`, values, () => res.json({ success: true }));
    });
});

app.get('/api/stores/owned/:owner', (req, res) => { db.all(`SELECT * FROM stores WHERE owner = ?`, [req.params.owner], (err, rows) => res.json(rows || [])); });
app.post('/api/store/status', (req, res) => {
    const me = requireUser(req, res); if (!me) return;   // ★신원=토큰
    db.get(`SELECT owner FROM stores WHERE id = ?`, [req.body.id], (e, row) => {
        if (!row) return res.status(404).json({ error: '상점이 존재하지 않습니다.' });
        if (row.owner !== me && !isAdminName(me)) return res.status(403).json({ error: '본인 상점만 변경 가능합니다.' });
        db.run(`UPDATE stores SET status = ? WHERE id = ?`, [req.body.status, req.body.id], () => res.json({ success: true }));
    });
});

// 🚀 [v7p4] 상점 카테고리 변경 (본인 상점만)
app.post('/api/store/category', (req, res) => {
    const me = requireUser(req, res); if (!me) return;   // ★신원=토큰(본문 owner 무시)
    const { id, category } = req.body;
    if(!id || !category) return res.status(400).json({ error: 'id, category 필수' });
    db.get(`SELECT owner FROM stores WHERE id = ?`, [id], (err, row) => {
        if(err || !row) return res.status(404).json({ error: '상점을 찾을 수 없음' });
        if(row.owner !== me && !isAdminName(me)) return res.status(403).json({ error: '본인 상점만 수정 가능' });
        db.run(`UPDATE stores SET category = ? WHERE id = ?`, [category, id], (uerr) => uerr ? res.status(500).json({ error: uerr.message }) : res.json({ success: true }));
    });
});
app.get('/api/stores/active', (req, res) => { db.all(`SELECT * FROM stores WHERE status = 'active'`, [], (err, rows) => res.json(rows || [])); });
// 🚀 단일 상점 상세 (배경/소개 포함)
app.get('/api/store/:id', (req, res) => { db.get(`SELECT * FROM stores WHERE id = ?`, [req.params.id], (err, row) => res.json(row || {})); });

// 🚀 디지털 거래소 메인 쇼케이스: 최신 등록 브랜드 + 각 브랜드의 최신 상품 4개 썸네일
app.get('/api/stores/showcase', (req, res) => {
    db.all(`SELECT * FROM stores WHERE status = 'active' ORDER BY id DESC LIMIT 30`, [], (err, stores) => {
        if(err || !stores) return res.json([]);
        if(stores.length === 0) return res.json([]);
        const tasks = stores.map(st => new Promise(resolve => {
            db.all(`SELECT id, name, thumbnail, price_stream, price_original FROM products WHERE storeId = ? ORDER BY id DESC LIMIT 4`, [st.id], (e, prods) => {
                resolve({ ...st, latestProducts: prods || [], productCount: (prods || []).length });
            });
        }));
        Promise.all(tasks).then(results => {
            // 🚀 상품이 있는 브랜드를 우선 노출, 그 다음 빈 브랜드
            results.sort((a, b) => {
                if((b.latestProducts.length > 0) !== (a.latestProducts.length > 0)) {
                    return (b.latestProducts.length > 0) ? 1 : -1;
                }
                return 0; // 이미 id DESC 정렬됨
            });
            res.json(results);
        }).catch(() => res.json([]));
    });
});

app.post('/api/store/close', (req, res) => { db.serialize(() => { db.run(`DELETE FROM products WHERE storeId = ? AND seller = ?`, [req.body.id, req.body.owner]); db.run(`DELETE FROM stores WHERE id = ? AND owner = ?`, [req.body.id, req.body.owner], () => res.json({ success: true })); }); });
app.post('/api/admin/store/close', (req, res) => { 
    if(!requireAdmin(req,res)) return;
    db.serialize(() => { db.run(`DELETE FROM products WHERE storeId = ?`, [req.body.id]); db.run(`DELETE FROM stores WHERE id = ?`, [req.body.id], () => res.json({ success: true })); }); 
});

app.post('/api/products/encrypt-build', (req, res) => {
    try {
        const payloadBuffer = Buffer.from(req.body.encryptedPayload || '', 'utf-8');
        let ratio = 0;
        try {
            const compressed = zlib.deflateSync(payloadBuffer);
            ratio = Math.round((1 - (compressed.length / payloadBuffer.length)) * 100);
            if (ratio < 0 || isNaN(ratio)) ratio = Math.floor(Math.random() * 5) + 80; 
        } catch(e) { ratio = 85; }

        const block_hash = crypto.createHash('sha256').update(payloadBuffer).digest('hex');
        const sign = crypto.createSign('SHA256'); sign.update(block_hash);
        const ecc_signature = sign.sign(privateKey, 'hex');
        
        const pid = req.body.storeId.startsWith('room_msg_') ? req.body.storeId + '_' + Date.now() : 'PRD_' + Date.now();
        const isPackage = req.body.is_package ? 1 : 0;
        const packageData = req.body.package_data || null;
        // 🔗 링크 상품: 홈페이지 주소는 관리자(세션 토큰)만 등록 가능. 비관리자가 보내면 무시.
        const linkUrl = (req.body.link_url && isAdminName(authUser(req))) ? String(req.body.link_url).trim() : null;

        db.run(`INSERT INTO products (id, storeId, type, name, description, price_stream, price_original, stream_time, stream_unit, seller, thumbnail, encryptedPayload, compression_ratio, block_hash, ecc_signature, package_data, is_package, link_url, rx_category) VALUES (?, ?, 'html_enc', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
            [pid, req.body.storeId, req.body.name, req.body.description, Number(req.body.price_stream)||0, Number(req.body.price_original)||0, Number(req.body.stream_time)||0, req.body.stream_unit, req.body.seller, req.body.thumbnail, req.body.encryptedPayload, ratio, block_hash, ecc_signature, packageData, isPackage, linkUrl, (req.body.rxCategory||null)], function(err) {
                if(err) return res.status(500).json({error: err.message});
                res.json({ success: true, id: pid, ratio, block_hash, ecc_signature });
            });
    } catch(err) { res.status(500).json({error: "상품 패키징 실패"}); }
});

// 🚀 구매 확정 시 작성된 폼 데이터 + 첨부 파일을 판매자에게 채팅으로 전달
// 🚀 [v6] 주문서 제출 (구매 확정 X → 'pending' 상태로 판매자 승인 대기)
app.post('/api/product/submit-order', (req, res) => {
    const { productId, buyer, seller, bundle_html, memo, form_data, pdf_filled_data, buyer_info, status } = req.body;
    const date = new Date().toLocaleString('ko-KR');
    const ordStatus = status || 'pending'; // 기본은 pending
    // 💳 결제수단(구매자 선택). 카드면 주문 시점에 PG 승인(외부 카드 캡처) → 승인 실패 시 주문 거부.
    const method = req.body.payMethod === 'card' ? 'card' : 'balance';
    // 🔒 금액 서버검증: 일반 상품은 클라이언트 amount를 무시하고 서버 상품가(price_original||price_stream)로 강제(1원 주문 방지).
    //    기공소 의뢰서(rx_form=1)는 재견적/자동산정 금액이므로 전송값 유지.
    db.get(`SELECT rx_form, price_original, price_stream FROM products WHERE id = ?`, [productId], (pe, prod) => {
        if (pe) return res.status(500).json({ error: pe.message });
        let amount = Number(req.body.amount) || 0;
        if (prod && !prod.rx_form) amount = Number(prod.price_original) || Number(prod.price_stream) || 0;
        const _doInsert = (pgApproval) => {
        db.run(`INSERT INTO product_orders (productId, buyer, seller, bundle_html, memo, form_data, pdf_filled_data, buyer_info, status, amount, created_at, pay_method, pg_approval, patientKey) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
            [productId, buyer, seller, bundle_html || '', memo || '', JSON.stringify(form_data || {}), pdf_filled_data || '', JSON.stringify(buyer_info || {}), ordStatus, amount || 0, date, method, pgApproval, String(req.body.patientKey || (buyer_info && buyer_info.patientKey) || '')],
            function(err) {
                if(err) return res.status(500).json({ error: err.message });
                const orderId = this.lastID;
                // 💬 주문 묶음 HTML에 '항시 대화방 버튼(FAB)' 주입 — orderId가 있어야 room_ord_ 를 심을 수 있어 저장 후 처리.
                try { const fab = _orderChatFab(orderId); if (fab) db.run(`UPDATE product_orders SET bundle_html = COALESCE(bundle_html,'') || ? WHERE id = ?`, [fab, orderId], () => {}); } catch (_) {}
                // 🔔 판매자에게 새 주문 푸시(앱이 꺼져 있어도 수신) — 주문 대화방으로 딥링크
                try { sendPushToUser(seller, { title: '🛒 새 주문 요청', body: (buyer || '고객') + ' 님이 주문서를 보냈습니다.', data: { roomId: _orderRoomId(orderId) } }); } catch (_) {}
                res.json({ success: true, orderId, payMethod: method, approvalNo: pgApproval, amount });
            });
        };
        // 💳 카드결제면 '가맹점 MID 게이트' 통과 후 PG 승인 → 주문 생성. 아니면 바로 생성.
        if (method === 'card' && amount > 0) {
            _requireSellerMid(seller, (blocked) => {
                if (blocked) return res.status(409).json({ error: blocked });
                const auth = _pgAuthorize({ payer: buyer, amount, method: 'card', cardPw: req.body.cardPw });
                if (!auth.ok) return res.status(400).json({ error: '카드 승인 실패: ' + (auth.error || '') });
                _doInsert(auth.approvalNo);
            });
        } else {
            _doInsert(null);
        }
    });
});

// 💬 [채팅 상태알림] 주문 상태가 바뀔 때 구매자·판매자 채팅방에 시스템 메시지 기록 + order_status 이벤트(카드 갱신용) 방출.
function _orderRoomId(orderId) { return 'room_ord_' + orderId; }   // 💬 주문별 고유 대화방 id
// 💬 주문 묶음 HTML에 넣는 '항시 대화방 버튼(FAB)' — 동일 아이콘·배치. 거래완료로 나간 대화방이면 "나간 대화방" 표시.
const PUBLIC_URL = 'https://earth.rayaox.com';
function _orderChatFab(orderId) {
    const rid = 'room_ord_' + orderId;
    const url = PUBLIC_URL + '/?openroom=' + encodeURIComponent(rid);
    const st = PUBLIC_URL + '/api/chat/room-left?roomId=' + encodeURIComponent(rid);
    return '\n<style>@media print{#fabChatBtn,#fabChatLeft{display:none!important;}}</style>'
        + '\n<a href="' + url + '" target="_blank" id="fabChatBtn" title="대화방 열기" class="noprint" style="position:fixed;right:20px;bottom:20px;z-index:99999;width:58px;height:58px;border-radius:20px 20px 20px 6px;background:#d6006e;box-shadow:0 8px 24px rgba(214,0,110,.45);display:flex;align-items:center;justify-content:center;text-decoration:none;">'
        + '<span style="display:flex;gap:5px;align-items:center;"><span style="width:8px;height:8px;border-radius:50%;background:#fff;display:block;"></span><span style="width:8px;height:8px;border-radius:50%;background:#fff;display:block;"></span><span style="width:8px;height:8px;border-radius:50%;background:#fff;display:block;"></span></span>'
        + '<span id="fabChatLeft" style="display:none;position:absolute;inset:0;border-radius:20px 20px 20px 6px;background:rgba(30,41,59,.9);color:#fff;font-size:10px;font-weight:800;align-items:center;justify-content:center;text-align:center;line-height:1.2;">나간<br>대화방</span></a>'
        + '<scr' + 'ipt>(function(){try{var f=document.getElementById("fabChatBtn");if(!f)return;fetch("' + st + '").then(function(r){return r.json();}).then(function(j){if(j&&j.left){var lo=document.getElementById("fabChatLeft");if(lo)lo.style.display="flex";}}).catch(function(){});}catch(e){}})();</scr' + 'ipt>';
}
function _notifyOrderStatus(buyer, seller, orderId, status, msg, actor) {
    try {
        const roomId = _orderRoomId(orderId);
        _setOrderRoom(roomId, buyer, seller);   // 참가자 캐시 보강(소켓 전송용)
        if (msg) {
            const date = new Date().toLocaleString('ko-KR');
            db.run(`INSERT INTO chats (roomId, sender, senderPic, message, date, created_at) VALUES (?, '__system__', NULL, ?, ?, ?)`, [roomId, msg, date, new Date().toISOString()], function() {
                try { _emitToRoomUsers(roomId, 'receive_message', { roomId, sender: '__system__', message: msg, id: this.lastID, date }); } catch (_) {}
            });
            // 🔔 주문 상태 변경 푸시(앱 꺼져 있어도 수신) — 행위자(actor) 제외한 상대에게
            try {
                const clean = String(msg).replace(/<[^>]+>/g, '').replace(/\s+/g, ' ').trim().slice(0, 70);
                [buyer, seller].filter(u => u && u !== actor).forEach(u => sendPushToUser(u, { title: '🛒 주문 알림', body: clean, data: { roomId } }));
            } catch (_) {}
        }
        try { _emitToRoomUsers(roomId, 'order_status', { orderId, status, buyer, seller }); } catch (_) {}   // 채팅 주문카드 실시간 갱신
    } catch (_) {}
}
// 💬 구매확정 시 해당 주문 대화방 종료(목록에서 사라짐). ended=1 + 양측에 room_closed 이벤트.
function _closeOrderRoom(orderId, buyer, seller) {
    try {
        const roomId = _orderRoomId(orderId);
        _setOrderRoom(roomId, buyer, seller);
        db.run(`UPDATE chat_rooms SET ended = 1 WHERE roomId = ?`, [roomId], () => {});
        try { _emitToRoomUsers(roomId, 'room_closed', { roomId, orderId, buyer, seller }); } catch (_) {}
    } catch (_) {}
}

// 🦷 [기공소] 거래 성립 시(승인) 해당 상점이 기공소면 구매자 즐겨찾기에 자동 등록.
function _autoFavIfLab(buyer, productId) {
    try {
        db.get(`SELECT s.name AS sname, s.category AS cat FROM products p LEFT JOIN stores s ON p.storeId = s.id WHERE p.id = ?`, [productId], (e, row) => {
            if (!row || row.cat !== 'dental_lab' || !row.sname) return;
            db.get(`SELECT id FROM favorite_stores WHERE userName = ? AND targetStore = ?`, [buyer, row.sname], (e2, fav) => {
                if (!fav) db.run(`INSERT INTO favorite_stores (userName, targetStore) VALUES (?, ?)`, [buyer, row.sname], () => {});
            });
        });
    } catch (_) {}
}

// 💰 [에스크로] 주문 상품의 상점이 Admin 통합관리(admin_managed=1)인지 조회 → cb(managed:boolean, store)
function _orderStoreManaged(ord, cb) {
    db.get(`SELECT s.id AS sid, s.admin_managed AS am, s.name AS sname, s.category AS cat FROM products p LEFT JOIN stores s ON p.storeId = s.id WHERE p.id = ?`, [ord.productId], (e, row) => {
        cb(!!(row && Number(row.am) === 1), row || null);
    });
}

// 🚀 [v6] 판매자가 주문 승인 → 결제 처리 + status='approved'
//  · 일반 상점: 배민식 카드수령(잔액 이동 없이 매출기록만).
//  · 💰 Admin 통합관리 상점: 승인 시 구매자 잔액 → Admin(hi840508) 보관(에스크로). 구매확정 후 정산으로 상점에 지급.
app.post('/api/order/approve', (req, res) => {
    const seller = requireUser(req, res); if (!seller) return;   // ★신원=토큰
    const { orderId } = req.body;
    db.get(`SELECT * FROM product_orders WHERE id = ?`, [orderId], (err, ord) => {
        if(err || !ord) return res.status(404).json({ error: '주문을 찾을 수 없음' });
        if(ord.seller !== seller) return res.status(403).json({ error: '본인에게 온 주문만 승인할 수 있습니다.' });
        if(ord.status === 'approved') return res.json({ success: true, message: '이미 승인됨', txId: ord.txId });   // 멱등
        if(ord.status !== 'pending') return res.status(400).json({ error: '이미 처리된 주문입니다.' });   // 취소/거절/확정/정산 등

        const amount = ord.amount || 0;
        const isCard = ord.pay_method === 'card';   // 💳 카드결제 주문(외부 카드 자금)
        db.get(`SELECT name FROM products WHERE id = ?`, [ord.productId], (e3, pRow) => {
            const pName = (pRow && pRow.name) || ord.productId;
            const date = new Date().toLocaleString('ko-KR');
            const payTag = isCard ? 'card' : 'balance';
            _orderStoreManaged(ord, (managed, info) => {
                const admin = _adminAccount();
                const isLab = !!(info && info.cat === 'dental_lab');
                // 🦷 기공소: 승인=금액확정만(결제 없음). status→awaiting_payment. 구매자가 결제해야 에스크로 보관 시작.
                if (isLab) {
                    if (amount <= 0) return res.status(400).json({ error: '금액이 확정되지 않았습니다. 먼저 확정 금액을 입력하고 승인하세요.' });
                    db.run(`UPDATE product_orders SET status='awaiting_payment' WHERE id=? AND status='pending'`, [orderId], function(fe){
                        if (fe) return res.status(500).json({ error: fe.message });
                        if (this.changes === 0) return res.status(400).json({ error: '이미 처리된 주문입니다.' });
                        _notifyOrderStatus(ord.buyer, ord.seller, orderId, 'awaiting_payment', `✅ [승인] 판매자가 금액(${amount.toLocaleString()}원)을 확정·승인했습니다. 결제하시면 진행됩니다.`);
                        return res.json({ success: true, awaitingPayment: true, amount });
                    });
                    return;
                }
                // 🔒 [간편 의뢰서 0원 우회 차단] 에스크로(Admin 통합관리) 상점 주문은 금액 미확정(<=0)이면 승인 불가 → 재견적으로 금액 확정 후 승인.
                if (managed && amount <= 0) return res.status(400).json({ error: '금액이 확정되지 않은 의뢰서입니다. 먼저 금액을 확정(재견적)하세요.' });
                if (managed && amount > 0) {
                    // 💰 에스크로: 승인 시 자금이 Admin 보관으로 이동. pending→approved 원자적 플립으로 동시 승인 이중결제 차단.
                    _tx(() => {
                        db.run('BEGIN IMMEDIATE');
                        db.run(`UPDATE product_orders SET status = 'approved' WHERE id = ? AND status = 'pending'`, [orderId], function(fe) {
                            if (fe) { db.run('ROLLBACK'); return res.status(500).json({ error: fe.message }); }
                            if (this.changes === 0) { db.run('ROLLBACK'); return res.status(400).json({ error: '이미 처리된 주문입니다.' }); }
                            const _afterHold = () => {
                                db.run(`INSERT INTO transactions (buyer, seller, productId, productName, amount, purchaseType, rawDate, date, pay_method, pg_approval) VALUES (?, ?, ?, ?, ?, 'original', ?, ?, ?, ?)`,
                                    [ord.buyer, ord.seller, ord.productId, pName, amount, new Date().toISOString(), date, payTag, ord.pg_approval || null],
                                    function(ie) {
                                        if (ie) { db.run('ROLLBACK'); return res.status(500).json({ error: ie.message }); }
                                        const txId = this.lastID;
                                        db.run(`UPDATE product_orders SET txId = ?, escrow_held = ? WHERE id = ?`, [txId, amount, orderId]);
                                        db.run('COMMIT', () => { _notifyOrderStatus(ord.buyer, ord.seller, orderId, 'approved', `✅ [주문 승인] 결제(${amount.toLocaleString()}원)가 완료되어 주문이 확정되었습니다. 배송을 준비합니다.`); _autoFavIfLab(ord.buyer, ord.productId); res.json({ success: true, txId, amount, escrow: true, payMethod: payTag }); });
                                    });
                            };
                            if (isCard) {
                                // 💳 카드 에스크로: 외부 카드 자금 → Admin 보관(구매자 지갑 미차감).
                                db.run(`UPDATE users SET balance = balance + ? WHERE name = ?`, [amount, admin], function(ue) {
                                    if (ue) { db.run('ROLLBACK'); return res.status(500).json({ error: ue.message }); }
                                    _afterHold();
                                });
                            } else {
                                // 잔액 에스크로: 구매자 잔액 → Admin 보관(원자적 조건부 차감).
                                db.run(`UPDATE users SET balance = balance - ? WHERE name = ? AND balance >= ?`, [amount, ord.buyer, amount], function(ue) {
                                    if (ue) { db.run('ROLLBACK'); return res.status(500).json({ error: ue.message }); }
                                    if (this.changes === 0) { db.run('ROLLBACK'); return res.status(400).json({ error: '구매자 잔액이 부족하여 승인할 수 없습니다. (에스크로 결제)' }); }
                                    db.run(`UPDATE users SET balance = balance + ? WHERE name = ?`, [amount, admin]);
                                    _afterHold();
                                });
                            }
                        });
                    });
                } else {
                    // ★배민식 카드수령 모델★(일반 상점): 승인 = 주문확정 + 매출기록만. 구매자 잔액 이동 없음. pending→approved 원자적 플립.
                    _tx(() => {
                        db.run('BEGIN IMMEDIATE');
                        db.run(`UPDATE product_orders SET status = 'approved' WHERE id = ? AND status = 'pending'`, [orderId], function(fe) {
                            if (fe) { db.run('ROLLBACK'); return res.status(500).json({ error: fe.message }); }
                            if (this.changes === 0) { db.run('ROLLBACK'); return res.status(400).json({ error: '이미 처리된 주문입니다.' }); }
                            db.run(`INSERT INTO transactions (buyer, seller, productId, productName, amount, purchaseType, rawDate, date, pay_method, pg_approval) VALUES (?, ?, ?, ?, ?, 'original', ?, ?, ?, ?)`,
                                [ord.buyer, ord.seller, ord.productId, pName, amount, new Date().toISOString(), date, payTag, ord.pg_approval || null],
                                function(ie) {
                                    if (ie) { db.run('ROLLBACK'); return res.status(500).json({ error: ie.message }); }
                                    const txId = this.lastID;
                                    db.run(`UPDATE product_orders SET txId = ? WHERE id = ?`, [txId, orderId]);
                                    db.run('COMMIT', () => { _notifyOrderStatus(ord.buyer, ord.seller, orderId, 'approved', '✅ [주문 승인] 주문이 확정되었습니다. 배송을 준비합니다.'); _autoFavIfLab(ord.buyer, ord.productId); res.json({ success: true, txId, amount, payMethod: payTag }); });
                                });
                        });
                    });
                }
            });
        });
    });
});

// 💳 구매자 결제 — 기공소가 금액확정·승인(awaiting_payment)한 주문을 구매자가 결제 → 에스크로 보관(→approved).
// 🔐 [카드결제 검증] KICC 결제창 승인(pg_payments)을 1회성으로 소비(consume). moid 없으면 mock(검증 생략). cb(err, pg|null)
function _consumePgPayment(moid, buyer, amount, cb, sellers) {
    moid = String(moid || '').trim();
    if (!moid && PG_PROVIDER === 'kicc') return cb(new Error('결제 정보가 없습니다. 다시 결제해 주세요.'));
    if (!moid) return cb(null, null);   // mock 모드(검증 없음)
    db.get(`SELECT * FROM pg_payments WHERE moid=?`, [moid], (e, p) => {
        if (e) return cb(e);
        if (!p) return cb(new Error('결제 정보를 찾을 수 없습니다.'));
        if (p.buyer !== buyer) return cb(new Error('결제자 정보가 일치하지 않습니다.'));
        if (p.status !== 'approved') return cb(new Error('승인되지 않았거나 이미 사용된 결제입니다.'));
        if (p.orderId || p.purpose) return cb(new Error('다른 주문에 쓴 결제입니다.'));
        if (p.cancels && p.cancels !== '[]') return cb(new Error('취소한 결제입니다.'));
        if (p.seller && (sellers || []).some(x => x !== p.seller)) return cb(new Error('다른 판매자에게 낸 결제입니다.'));
        if (p.own_mid && !(sellers || []).length) return cb(new Error('판매자를 확인하지 못했습니다.'));
        if (amount && Number(p.amount) !== Number(amount)) return cb(new Error('결제 금액이 주문 금액과 일치하지 않습니다.'));
        db.run(`UPDATE pg_payments SET status='captured', updated_at=? WHERE moid=? AND status='approved'`, [new Date().toISOString(), moid], function (ue) {
            if (ue) return cb(ue);
            if (this.changes === 0) return cb(new Error('이미 사용된 결제입니다.'));
            cb(null, p);
        });
    });
}
// 💳 주문 결제(카드 전용 — 잔액 폐지). KICC면 pgMoid 검증, mock이면 그대로 승인. 카드자금 → Admin 보관(에스크로).
app.post('/api/order/pay', (req, res) => {
    const buyer = requireUser(req, res); if (!buyer) return;   // ★신원=토큰
    const { orderId } = req.body;
    db.get(`SELECT * FROM product_orders WHERE id = ?`, [orderId], (err, ord) => {
        if (err || !ord) return res.status(404).json({ error: '주문을 찾을 수 없음' });
        if (ord.buyer !== buyer) return res.status(403).json({ error: '본인 주문만 결제할 수 있습니다.' });
        if (ord.status === 'approved') return res.json({ success: true, message: '이미 결제됨', txId: ord.txId });   // 멱등
        if (ord.status !== 'awaiting_payment') return res.status(400).json({ error: '결제할 수 있는 상태가 아닙니다.' });
        const amount = ord.amount || 0;
        if (!(amount > 0)) return res.status(400).json({ error: '확정 금액이 없습니다.' });
        _requireSellerMid(ord.seller, (blocked) => {   // 💳 가맹점 MID 게이트
        if (blocked) return res.status(409).json({ error: blocked });
        _consumePgPayment(req.body.pgMoid, buyer, amount, (pe, pg) => {
            if (pe) return res.status(400).json({ error: '카드 결제 검증 실패: ' + pe.message });
            const admin = _adminAccount();
            const pgApproval = pg ? (pg.approvalNo || null) : ('PGMOCK-' + Date.now());
            const pgTid = pg ? (pg.tid || null) : null, own = pg ? (pg.own_mid || null) : null;
            db.get(`SELECT name FROM products WHERE id = ?`, [ord.productId], (e3, pRow) => {
                const pName = (pRow && pRow.name) || ord.productId;
                const date = new Date().toLocaleString('ko-KR');
                _tx(() => {
                    db.run('BEGIN IMMEDIATE');
                    db.run(`UPDATE product_orders SET status='approved', pay_method='card', pg_approval=?, pg_tid=?, own_mid=? WHERE id=? AND status='awaiting_payment'`, [pgApproval, pgTid, own, orderId], function (fe) {
                        if (fe) { db.run('ROLLBACK'); return res.status(500).json({ error: fe.message }); }
                        if (this.changes === 0) { db.run('ROLLBACK'); return res.status(400).json({ error: '이미 처리된 주문입니다.' }); }
                        const makeKind = /^\[리메이크\]/.test(ord.memo || '') ? '리메이크' : (/^\[리페어\]/.test(ord.memo || '') ? '리페어' : '신규제작');
                        db.run(`INSERT INTO transactions (buyer, seller, productId, productName, amount, purchaseType, rawDate, date, pay_method, pg_approval, pg_tid, make_kind, own_mid, pg_moid) VALUES (?, ?, ?, ?, ?, 'original', ?, ?, 'card', ?, ?, ?, ?, ?)`,
                            [ord.buyer, ord.seller, ord.productId, pName, amount, new Date().toISOString(), date, pgApproval, pgTid, makeKind, own, pg ? pg.moid : null],
                            function (ie) {
                                if (ie) { db.run('ROLLBACK'); return res.status(500).json({ error: ie.message }); }
                                const txId = this.lastID;
                                db.run(`UPDATE product_orders SET txId=?, escrow_held=? WHERE id=?`, [txId, own ? 0 : amount, orderId]);
                                if (!own) db.run(`UPDATE users SET balance = balance + ? WHERE name = ?`, [amount, admin]);   // 카드자금 → Admin 에스크로 보관
                                db.run('COMMIT', () => { _notifyOrderStatus(ord.buyer, ord.seller, orderId, 'approved', `💳 [결제 완료] 결제(${amount.toLocaleString()}원)가 완료되었습니다. 판매자가 상품을 준비합니다.`); _autoFavIfLab(ord.buyer, ord.productId); res.json({ success: true, txId, amount, escrow: true, payMethod: 'card' }); });
                            });
                    });
                });
            });
        }, [ord.seller]);
        });
    });
});

// 🚀 [v6] 판매자가 주문 거절
app.post('/api/order/reject', (req, res) => {
    const seller = requireUser(req, res); if (!seller) return;   // ★신원=토큰
    const { orderId, reason } = req.body;
    db.get(`SELECT buyer, seller, status FROM product_orders WHERE id = ?`, [orderId], (err, ord) => {
        if(err || !ord) return res.status(404).json({ error: '주문을 찾을 수 없음' });
        if(ord.seller !== seller) return res.status(403).json({ error: '본인에게 온 주문만 거절할 수 있습니다.' });
        if(ord.status !== 'pending') return res.status(400).json({ error: '이미 처리된 주문입니다.' });
        db.run(`UPDATE product_orders SET status = 'rejected', memo = COALESCE(memo, '') || ? WHERE id = ? AND status = 'pending'`, ['\n[거절 사유] ' + (reason||''), orderId], () => {
            // ⏱ 거절 후 새 대화가 없으면 24시간 뒤 대화방 자동 삭제(모든 참여자). 거절 안내 메시지 이후 id 기준.
            const roomId = _orderRoomId(orderId);
            _setOrderRoom(roomId, ord.buyer, ord.seller);
            const date = new Date().toLocaleString('ko-KR');
            const msg = '❌ [주문 거절] 판매자가 주문을 거절했습니다.' + (reason ? (' 사유: ' + reason) : '') + '\n※ 새로운 대화가 없으면 24시간 후 이 대화방은 자동으로 사라집니다.';
            db.run(`INSERT INTO chats (roomId, sender, senderPic, message, date, created_at) VALUES (?, '__system__', NULL, ?, ?, ?)`, [roomId, msg, date, new Date().toISOString()], function() {
                const mid = this.lastID;
                try { _emitToRoomUsers(roomId, 'receive_message', { roomId, sender: '__system__', message: msg, id: mid, date }); } catch (_) {}
                try { _emitToRoomUsers(roomId, 'order_status', { orderId, status: 'rejected', buyer: ord.buyer, seller: ord.seller }); } catch (_) {}
                const expireAt = Date.now() + 24 * 60 * 60 * 1000;
                db.run(`UPDATE chat_rooms SET expire_at = ?, expire_after_id = ? WHERE roomId = ?`, [expireAt, mid, roomId], () => {});
                res.json({ success: true });
            });
        });
    });
});

// ⏱ 거절 대화방 자동 삭제 스윕: expire_at 경과 & 그 이후 새 대화 없으면 방+대화 삭제(모든 참여자에서 사라짐). 새 대화가 있으면 예약 취소.
function _rejectRoomSweep() {
    try {
        const now = Date.now();
        db.all(`SELECT roomId, expire_after_id, buyer, seller FROM chat_rooms WHERE expire_at IS NOT NULL AND expire_at <= ?`, [now], (e, rows) => {
            if (e || !rows || !rows.length) return;
            rows.forEach(r => {
                db.get(`SELECT MAX(id) AS mx FROM chats WHERE roomId = ?`, [r.roomId], (e2, row2) => {
                    const mx = (row2 && row2.mx) || 0;
                    if (mx > (r.expire_after_id || 0)) {
                        db.run(`UPDATE chat_rooms SET expire_at = NULL, expire_after_id = NULL WHERE roomId = ?`, [r.roomId], () => {});   // 새 대화 → 취소
                    } else {
                        db.run(`DELETE FROM chats WHERE roomId = ?`, [r.roomId], () => {});
                        db.run(`DELETE FROM chat_rooms WHERE roomId = ?`, [r.roomId], () => {});
                        try { _emitToRoomUsers(r.roomId, 'room_closed', { roomId: r.roomId, buyer: r.buyer, seller: r.seller }); } catch (_) {}
                    }
                });
            });
        });
    } catch (_) {}
}
setTimeout(_rejectRoomSweep, 40 * 1000);
setInterval(_rejectRoomSweep, 30 * 60 * 1000);

// ⏱ 고객센터(이재준) 대화방의 24시간 지난 대화 자동 삭제
function _customerCenterSweep() {
    try {
        const cutoff = new Date(Date.now() - 24 * 60 * 60 * 1000).toISOString();
        db.run(`DELETE FROM chats WHERE roomId LIKE 'room_msg_%' AND roomId LIKE '%이재준%' AND created_at IS NOT NULL AND created_at < ?`, [cutoff], function() {
            if (this && this.changes) console.log('[고객센터] 24시간 경과 대화 ' + this.changes + '건 자동삭제');
        });
    } catch (_) {}
}
setTimeout(_customerCenterSweep, 50 * 1000);
setInterval(_customerCenterSweep, 60 * 60 * 1000);

// 🚀 [v6] 구매자가 자신의 pending 주문 취소
app.post('/api/order/cancel', (req, res) => {
    const buyer = requireUser(req, res); if (!buyer) return;   // ★신원=토큰
    const { orderId } = req.body;
    db.get(`SELECT buyer, seller, status FROM product_orders WHERE id = ?`, [orderId], (err, ord) => {
        if(err || !ord) return res.status(404).json({ error: '주문을 찾을 수 없음' });
        if(ord.buyer !== buyer) return res.status(403).json({ error: '본인 주문만 취소 가능' });
        if(ord.status !== 'pending') return res.status(400).json({ error: 'pending 상태만 취소 가능' });
        db.run(`UPDATE product_orders SET status = 'cancelled' WHERE id = ?`, [orderId], () => {
            // ⏱ 취소 후 새 대화가 없으면 24시간 뒤 대화방 자동 삭제(거절과 동일 메커니즘 — _rejectRoomSweep).
            const roomId = _orderRoomId(orderId);
            _setOrderRoom(roomId, ord.buyer, ord.seller);
            const date = new Date().toLocaleString('ko-KR');
            const msg = '🚫 [주문 취소] 구매자가 주문을 취소했습니다.\n※ 새로운 대화가 없으면 24시간 후 이 대화방은 자동으로 사라집니다.';
            db.run(`INSERT INTO chats (roomId, sender, senderPic, message, date, created_at) VALUES (?, '__system__', NULL, ?, ?, ?)`, [roomId, msg, date, new Date().toISOString()], function() {
                const mid = this.lastID;
                try { _emitToRoomUsers(roomId, 'receive_message', { roomId, sender: '__system__', message: msg, id: mid, date }); } catch (_) {}
                try { _emitToRoomUsers(roomId, 'order_status', { orderId, status: 'cancelled', buyer: ord.buyer, seller: ord.seller }); } catch (_) {}
                const expireAt = Date.now() + 24 * 60 * 60 * 1000;
                db.run(`UPDATE chat_rooms SET expire_at = ?, expire_after_id = ? WHERE roomId = ?`, [expireAt, mid, roomId], () => {});
                res.json({ success: true });
            });
        });
    });
});

// 💰 [간편 의뢰서 재견적/금액 확정] 판매자(기공소)가 대기(pending) 주문의 금액을 확정. 에스크로 0원 우회 방지 — 승인 전 필수.
app.post('/api/order/requote', (req, res) => {
    const seller = requireUser(req, res); if (!seller) return;   // ★신원=토큰
    const { orderId } = req.body;
    const amount = Math.floor(Number(req.body.amount) || 0);
    if (!(amount > 0)) return res.status(400).json({ error: '재견적 금액을 확인하세요. (1원 이상)' });
    db.get(`SELECT buyer, seller, status, bundle_html FROM product_orders WHERE id = ?`, [orderId], (e, ord) => {
        if (e || !ord) return res.status(404).json({ error: '주문을 찾을 수 없음' });
        if (ord.seller !== seller) return res.status(403).json({ error: '본인에게 온 주문만 재견적할 수 있습니다.' });
        if (ord.status !== 'pending') return res.status(400).json({ error: '대기(pending) 주문만 재견적할 수 있습니다.' });
        // 🧾 기공 의뢰서의 '금액 미정'을 최종 확정 금액으로 갱신(마지막 금액 미정 항목 = 이번 사이클/리메이크 #2).
        let nb = ord.bundle_html || '';
        const finalDiv = `<div class="amt" style="color:#2563eb;">최종 확정 금액: ${amount.toLocaleString()}원</div>`;
        const amtRe = /<div class="amt"[^>]*>[^<]*금액 미정[^<]*<\/div>/;
        if (amtRe.test(nb)) nb = nb.replace(amtRe, finalDiv);
        else if (nb.includes('</body>')) nb = nb.replace('</body>', finalDiv + '</body>');
        else nb += finalDiv;
        db.run(`UPDATE product_orders SET amount = ?, bundle_html = ? WHERE id = ? AND status = 'pending'`, [amount, nb, orderId], function(ue) {
            if (ue) return res.status(500).json({ error: ue.message });
            if (this.changes === 0) return res.status(400).json({ error: '이미 처리된 주문입니다.' });
            _notifyOrderStatus(ord.buyer, ord.seller, orderId, 'pending', `💰 [금액 확정] 의뢰 금액이 ${amount.toLocaleString()}원으로 확정되었습니다. 승인 시 결제됩니다.`);
            res.json({ success: true, orderId, amount });
        });
    });
});

// 🚚 판매자: 주문 상태 변경 (배송 등록/배송 완료/환불 수락). 배송 등록은 선택(송장 없이도 배송중 가능).
//  status: 'shipping'(배송중) | 'delivered'(배송완료) | 'refunded'(환불수락)
app.post('/api/order/status', (req, res) => {
    const seller = requireUser(req, res); if (!seller) return;   // ★신원=토큰
    const { orderId, status, tracking } = req.body || {};
    const allowed = ['shipping', 'delivered', 'refunded'];
    if (!allowed.includes(status)) return res.status(400).json({ error: '허용되지 않은 상태' });
    db.get(`SELECT * FROM product_orders WHERE id = ?`, [orderId], (err, ord) => {
        if (err || !ord) return res.status(404).json({ error: '주문을 찾을 수 없음' });
        if (ord.seller !== seller) return res.status(403).json({ error: '본인 판매 주문만 변경 가능' });
        if (status === 'refunded') {
            // ★환불 수락★: 매출 취소 표시 + (에스크로 상점이면) Admin 보관금액을 구매자에게 반환. 중복환불·미결제환불·정산완료 차단.
            if (ord.status === 'refunded') return res.status(400).json({ error: '이미 환불 처리된 주문입니다.' });
            if (ord.settled) return res.status(400).json({ error: '이미 정산 완료된 주문은 환불할 수 없습니다.' });
            if (ord.status === 'confirmed') return res.status(400).json({ error: '구매확정된 주문은 환불할 수 없습니다.' });
            if (!['approved', 'shipping', 'delivered', 'refund_requested'].includes(ord.status)) return res.status(400).json({ error: '배송 완료 전(구매확정 전) 주문만 환불할 수 있습니다.' });
            const hold = ord.escrow_held || 0;
            const paid = hold || (ord.own_mid ? Number(ord.amount) || 0 : 0);   // 가맹점 MID 결제는 보관금이 없다
            const isCard = ord.pay_method === 'card';   // 💳 카드결제 주문 → PG 취소(카드사로 환불), 구매자 지갑 미입금
            const _refundMsg = paid > 0
                ? (isCard ? `↩️ [환불 완료] 카드 결제(${paid.toLocaleString()}원)가 취소되어 카드사로 환불됩니다.` : `↩️ [환불 완료] 결제금액(${hold.toLocaleString()}원)이 구매자에게 환불되었습니다.`)
                : '↩️ [환불 처리] 주문이 환불 처리되었습니다.';
            const _finish = () => db.run(`UPDATE product_orders SET status = 'refunded', escrow_held = 0 WHERE id = ?`, [orderId], () => { _notifyOrderStatus(ord.buyer, ord.seller, orderId, 'refunded', _refundMsg + ' 이 대화방은 종료됩니다.'); _closeOrderRoom(orderId, ord.buyer, ord.seller); res.json({ success: true, refundedToBuyer: (hold > 0 && !isCard) ? hold : 0, refundedToCard: (paid > 0 && isCard) ? paid : 0 }); });
            const _markTx = () => {
                if (ord.txId) {
                    db.get(`SELECT * FROM transactions WHERE id = ?`, [ord.txId], (e3, otx) => {
                        db.run(`UPDATE transactions SET refunded = 1 WHERE id = ?`, [ord.txId]);   // 매출 취소(구매내역·정산에서 제외)
                        if (otx) {
                            const now = new Date().toLocaleString('ko-KR'); const rawDate = new Date().toISOString();
                            db.run(`INSERT INTO transactions (buyer, seller, productId, productName, amount, purchaseType, rawDate, date, refunded) VALUES (?, ?, ?, ?, ?, 'refund', ?, ?, 1)`,
                                [otx.seller, otx.buyer, otx.productId, `[매출취소] ${otx.productName || ''}`, otx.amount, rawDate, now], () => _finish());
                        } else { _finish(); }
                    });
                } else { _finish(); }
            };
            const _move = () => { if (hold > 0) {
                // 💰 에스크로 반환: Admin 보관금액 차감(원자적). 잔액결제면 구매자 지갑 환불, 카드결제면 PG 취소(구매자 지갑 미입금).
                const admin = _adminAccount();
                _tx(() => {
                    db.run('BEGIN IMMEDIATE');
                    db.run(`UPDATE users SET balance = balance - ? WHERE name = ? AND balance >= ?`, [hold, admin, hold], function(ue) {
                        if (ue) { db.run('ROLLBACK'); return res.status(500).json({ error: ue.message }); }
                        if (this.changes === 0) { db.run('ROLLBACK'); return res.status(400).json({ error: 'Admin 보관 잔액이 부족하여 환불할 수 없습니다.' }); }
                        if (!isCard) db.run(`UPDATE users SET balance = balance + ? WHERE name = ?`, [hold, ord.buyer]);   // 카드는 외부 환불
                        db.run('COMMIT', () => _markTx());
                    });
                });
            } else { _markTx(); } };
            if (_refundBusy.has(ord.id)) return res.status(409).json({ error: '환불을 처리하고 있습니다. 잠시만 기다려 주세요.' });
            _refundBusy.add(ord.id); res.on('close', () => _refundBusy.delete(ord.id));
            _refundOrderCard(ord, hold).then(c => c.ok ? _move() : res.status(502).json({ error: c.error })).catch(e => { console.error('카드 취소 오류:', e.message); res.status(500).json({ error: '카드 취소를 처리하지 못했습니다. 관리자에게 문의해 주세요.' }); });
        } else {
            // 배송완료 시각 기록(자동확정 5영업일 기준). 배송중/완료 상태 변경.
            const dlvAt = (status === 'delivered') ? (ord.delivered_at || new Date().toISOString()) : ord.delivered_at;
            const _trk = tracking || ord.tracking || null;
            db.run(`UPDATE product_orders SET status = ?, tracking = ?, courier = ?, delivered_at = ? WHERE id = ?`, [status, _trk, req.body.courier || ord.courier || null, dlvAt || null, orderId], () => {
                const msg = status === 'delivered' ? '📦 [상품서비스 제공 완료] 상품서비스가 제공되었습니다. 확인 후 완료(구매확정)를 눌러주세요. 구매 확정 버튼을 누르지 않아도 5영업일 후 자동 구매 확정 됩니다.'
                          : (_trk ? `🚚 [배송 시작] 송장번호 ${_trk} 로 배송이 시작되었습니다.` : '🚚 [배송 시작] 배송이 시작되었습니다.');
                _notifyOrderStatus(ord.buyer, ord.seller, orderId, status, msg);
                res.json({ success: true });
            });
        }
    });
});

// 💰 [에스크로] 구매자: 구매확정 → 정산대기(confirmed). 자금은 Admin이 계속 보관, 이후 Admin의 정산 버튼으로 상점에 지급.
//  배송완료(delivered) 또는 배송중(shipping) 주문을 구매자가 확정. (지급 이체는 여기서 하지 않음 — 정산 시 처리)
app.post('/api/order/confirm', (req, res) => {
    const buyer = requireUser(req, res); if (!buyer) return;
    const { orderId } = req.body;
    db.get(`SELECT * FROM product_orders WHERE id = ?`, [orderId], (err, ord) => {
        if (err || !ord) return res.status(404).json({ error: '주문을 찾을 수 없음' });
        if (ord.buyer !== buyer) return res.status(403).json({ error: '본인 주문만 확정할 수 있습니다.' });
        if (ord.status === 'confirmed') return res.json({ success: true, message: '이미 구매확정됨' });
        if (!['delivered', 'shipping', 'approved'].includes(ord.status)) return res.status(400).json({ error: '배송/승인 상태의 주문만 구매확정할 수 있습니다.' });
        const now = new Date();
        const month = _kstMonth();   // YYYY-MM (정산 귀속월, KST 기준)
        db.run(`UPDATE product_orders SET status = 'confirmed', confirmed_at = ?, settle_month = ? WHERE id = ?`, [now.toISOString(), month, orderId], () => { _notifyOrderStatus(ord.buyer, ord.seller, orderId, 'confirmed', '🎉 [구매 확정] 구매가 확정되었습니다. (정산 대기) 이 대화방은 종료됩니다.'); _closeOrderRoom(orderId, ord.buyer, ord.seller); res.json({ success: true }); });
    });
});

// 🔁 [리메이크/리페어] 구매자가 배송 단계 주문에 대해 재제작/수리를 요청 → 원주문 복제한 새 pending 주문 생성.
//   이후 흐름은 처음 구매와 동일: 기공소 금액확정·승인(awaiting_payment) → 구매자 결제 → 배송 → 구매확정 → 정산(수수료 동일).
app.post('/api/order/remake', (req, res) => {
    const buyer = requireUser(req, res); if (!buyer) return;
    const kind = req.body.kind === 'repair' ? 'repair' : 'remake';
    const label = kind === 'repair' ? '리페어' : '리메이크';
    const reason = (req.body.reason || '').toString().slice(0, 500);
    const orderId = req.body.orderId;
    db.get(`SELECT * FROM product_orders WHERE id = ?`, [orderId], (err, ord) => {
        if (err || !ord) return res.status(404).json({ error: '주문을 찾을 수 없음' });
        if (ord.buyer !== buyer) return res.status(403).json({ error: '본인 주문만 요청할 수 있습니다.' });
        if (!['shipping', 'delivered'].includes(ord.status)) return res.status(400).json({ error: '배송(제작완료·배송중/배송완료) 단계 주문만 리메이크/리페어를 요청할 수 있습니다.' });
        const date = new Date().toLocaleString('ko-KR');
        // 1) 원 사이클(현재 배송분) 구매확정 처리 → 정산 대상. 단, 대화방은 유지(리메이크 진행).
        const nowISO = new Date().toISOString();
        db.run(`UPDATE product_orders SET status='confirmed', confirmed_at=?, settle_month=? WHERE id=? AND status IN ('shipping','delivered')`, [nowISO, _kstMonth(), orderId], function() {
            // 2) 같은 기공 의뢰서에 '기공물 정보 #2 (리메이크/리페어)'를 추가한 새 주문 생성(처음 구매와 동일 흐름).
            const sec2 = `<h2>기공물 정보 #2 · ${label}</h2>`
                + `<div class="grid"><div><b>구분</b> ${label}</div><div><b>원주문</b> #${orderId}</div></div>`
                + (reason ? `<div class="sec">요청사항: ${String(reason).replace(/</g, '&lt;')}</div>` : '')
                + `<div class="amt" style="color:#b45309;">금액 미정 (기공소 확정 예정)</div>`;
            let nb = ord.bundle_html || '';
            if (nb.includes('</body>')) nb = nb.replace('</body>', sec2 + '</body>'); else nb += sec2;
            const newMemo = `[${label}] 원주문 #${orderId}` + (reason ? (' · ' + reason) : '');
            db.run(`INSERT INTO product_orders (productId, buyer, seller, bundle_html, memo, form_data, pdf_filled_data, buyer_info, status, amount, created_at, pay_method, remake_of) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', 0, ?, 'balance', ?)`,
                [ord.productId, ord.buyer, ord.seller, nb, newMemo, ord.form_data || '{}', '', ord.buyer_info || '{}', date, orderId],
                function(ie) {
                    if (ie) return res.status(500).json({ error: ie.message });
                    const newId = this.lastID;
                    db.get(`SELECT p.name AS pname, s.id AS sid, s.name AS sname FROM products p LEFT JOIN stores s ON p.storeId = s.id WHERE p.id = ?`, [ord.productId], (e2, row) => {
                        _notifyOrderStatus(ord.buyer, ord.seller, newId, 'pending', `🔁 [${label} 요청] 구매자가 ${label}를 요청했습니다. 판매자가 금액을 확정·승인하면 결제 후 진행됩니다.`);
                        try { sendPushToUser(ord.seller, { title: `🔁 ${label} 요청`, body: (ord.buyer || '고객') + ' 님이 재작업을 요청했습니다.', data: { roomId: _orderRoomId(newId) } }); } catch (_) {}
                        res.json({ success: true, orderId: newId, label, seller: ord.seller, storeId: (row && row.sid) || '', storeName: (row && row.sname) || '', productName: (row && row.pname) || label });
                    });
                });
        });
    });
});

// 💰 [에스크로] 구매자: 환불 요청 → status='refund_requested'. 상점 주인이 /api/order/status(refunded)로 승인하면 Admin 보관금 → 구매자 반환.
app.post('/api/order/refund-request', (req, res) => {
    const buyer = requireUser(req, res); if (!buyer) return;
    const { orderId, reason } = req.body;
    db.get(`SELECT * FROM product_orders WHERE id = ?`, [orderId], (err, ord) => {
        if (err || !ord) return res.status(404).json({ error: '주문을 찾을 수 없음' });
        if (ord.buyer !== buyer) return res.status(403).json({ error: '본인 주문만 환불 요청할 수 있습니다.' });
        if (ord.settled) return res.status(400).json({ error: '정산 완료된 주문은 환불 요청할 수 없습니다.' });
        // 결제(에스크로 보관) 후 정산 전까지는 구매확정 상태여도 환불 요청 가능 — 판매자가 승인하면 보관금 반환.
        if (!['approved', 'shipping', 'delivered', 'confirmed'].includes(ord.status)) return res.status(400).json({ error: '결제 완료 후 정산 전 주문만 환불 요청할 수 있습니다.' });
        db.run(`UPDATE product_orders SET status = 'refund_requested', memo = COALESCE(memo,'') || ? WHERE id = ?`, ['\n[환불요청] ' + (reason || ''), orderId], () => { _notifyOrderStatus(ord.buyer, ord.seller, orderId, 'refund_requested', '↩️ [환불 요청] 구매자가 환불을 요청했습니다. 판매자 승인 시 환불됩니다.' + (reason ? ' 사유: ' + reason : '')); res.json({ success: true }); });
    });
});

// ✏️ [의뢰서 추가정보 수정] 구매자·판매자 모두 가능. ⛔ 금액은 절대 변경 불가(추가 정보 기입만).
//   buyer_info(환자명·차트·원장 등) 병합 + form_data.edits 로그 누적 + 메모 보완. 금액/품목가는 서버에서 건드리지 않음.
app.post('/api/order/:orderId/info', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const orderId = req.params.orderId;
    const b = req.body || {};
    db.get(`SELECT buyer, seller, status, buyer_info, form_data, memo FROM product_orders WHERE id = ?`, [orderId], (e, ord) => {
        if (e || !ord) return res.status(404).json({ error: '주문을 찾을 수 없음' });
        if (me !== ord.buyer && me !== ord.seller && !isAdminName(me)) return res.status(403).json({ error: '해당 주문의 당사자만 수정할 수 있습니다.' });
        if (['refunded', 'cancelled', 'rejected'].includes(ord.status)) return res.status(400).json({ error: '종료된 주문은 수정할 수 없습니다.' });
        const role = (me === ord.seller) ? 'seller' : (me === ord.buyer ? 'buyer' : 'admin');
        let bi = {}; try { bi = JSON.parse(ord.buyer_info || '{}') || {}; } catch (_) {}
        let fd = {}; try { fd = JSON.parse(ord.form_data || '{}') || {}; } catch (_) {}
        // 허용 필드만 병합(금액·품목 관련 필드는 무시)
        const allow = ['patient', 'patientName', 'chart', 'chartNo', 'doctor', 'name', 'phone', 'address', 'birth', 'gender', 'dueDate', 'shade', 'note'];
        const changed = {};
        if (b.info && typeof b.info === 'object') {
            allow.forEach(k => { if (b.info[k] != null && String(b.info[k]) !== String(bi[k] || '')) { bi[k] = String(b.info[k]); changed[k] = bi[k]; } });
        }
        const noteText = String(b.note || '').trim().slice(0, 1000);
        fd.edits = Array.isArray(fd.edits) ? fd.edits : [];
        if (noteText || Object.keys(changed).length) {
            fd.edits.push({ by: me, role, at: new Date().toISOString(), note: noteText, fields: changed });
        } else {
            return res.status(400).json({ error: '수정할 내용이 없습니다.' });
        }
        let memo = ord.memo || '';
        if (noteText) memo += `\n[보완·${role === 'seller' ? '판매자' : role === 'buyer' ? '구매자' : '관리자'}] ${noteText}`;
        db.run(`UPDATE product_orders SET buyer_info = ?, form_data = ?, memo = ? WHERE id = ?`,
            [JSON.stringify(bi), JSON.stringify(fd), memo, orderId], function (ue) {
                if (ue) return res.status(500).json({ error: ue.message });
                try { _notifyOrderStatus(ord.buyer, ord.seller, orderId, ord.status, `✏️ [의뢰서 보완] ${role === 'seller' ? '판매자' : '구매자'}가 의뢰서 정보를 추가/수정했습니다.` + (noteText ? ' 내용: ' + noteText : '')); } catch (_) {}
                res.json({ success: true, orderId, edits: fd.edits.length });
            });
    });
});

// ✏️ [의뢰서 양식 전체 수정] 원래 의뢰서 폼에서 품목·치식·정보를 수정. 구매자·판매자 모두 가능.
//   ⚠ 결제 전(status='pending' 또는 'awaiting_payment')에만 허용. 결제 후에는 수정 불가(금액 혼선 방지 — 필요 시 추가 결제 요청).
app.post('/api/order/:orderId/edit', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const orderId = req.params.orderId;
    const b = req.body || {};
    db.get(`SELECT buyer, seller, status, amount, form_data, buyer_info, bundle_html FROM product_orders WHERE id = ?`, [orderId], (e, ord) => {
        if (e || !ord) return res.status(404).json({ error: '주문을 찾을 수 없음' });
        if (me !== ord.buyer && me !== ord.seller && !isAdminName(me)) return res.status(403).json({ error: '해당 주문의 당사자만 수정할 수 있습니다.' });
        if (!['pending', 'awaiting_payment'].includes(ord.status)) return res.status(400).json({ error: '결제 전 주문만 수정할 수 있습니다. (결제 후에는 추가 결제 요청을 이용하세요)' });
        const role = (me === ord.seller) ? 'seller' : (me === ord.buyer ? 'buyer' : 'admin');
        let fd = {}; try { fd = JSON.parse(ord.form_data || '{}') || {}; } catch (_) {}
        const newFd = (b.form_data && typeof b.form_data === 'object') ? b.form_data : fd;
        newFd.edits = (Array.isArray(fd.edits) ? fd.edits : []).concat([{ by: me, role, at: new Date().toISOString(), note: '의뢰서 양식 수정' }]);
        let newBi = ord.buyer_info;
        if (b.buyer_info && typeof b.buyer_info === 'object') { try { newBi = JSON.stringify(b.buyer_info); } catch (_) {} }
        const newBundle = (typeof b.bundle_html === 'string' && b.bundle_html) ? b.bundle_html : ord.bundle_html;
        // 결제 전이므로 재계산 금액으로 그대로 갱신
        const reqAmount = Math.floor(Number(b.amount) || 0);
        const newAmount = (reqAmount > 0) ? reqAmount : ord.amount;
        db.run(`UPDATE product_orders SET form_data = ?, buyer_info = ?, bundle_html = ?, amount = ? WHERE id = ?`,
            [JSON.stringify(newFd), newBi, newBundle, newAmount, orderId], function (ue) {
                if (ue) return res.status(500).json({ error: ue.message });
                try { _notifyOrderStatus(ord.buyer, ord.seller, orderId, ord.status, `✏️ [의뢰서 수정] ${role === 'seller' ? '판매자' : '구매자'}가 의뢰서를 수정했습니다.` + (newAmount !== ord.amount ? ` (금액 ${Number(newAmount).toLocaleString()}원)` : '')); } catch (_) {}
                res.json({ success: true, orderId, amount: newAmount });
            });
    });
});

// 💳 [추가 결제 요청] 판매자가 금액 변경 사유 발생 시, 해당 주문 기반으로 '추가 결제 주문(애드온)'을 생성.
//   기존 주문/결제/정산 파이프라인 재사용: 새 주문 status=awaiting_payment → 구매자가 결제하면 에스크로 보관·정산.
app.post('/api/order/:orderId/surcharge', (req, res) => {
    const seller = requireUser(req, res); if (!seller) return;
    const parentId = req.params.orderId;
    const amount = Math.floor(Number(req.body.amount) || 0);
    const reason = String(req.body.reason || '').trim().slice(0, 300);
    const captureHtml = String(req.body.bundle_html || '');
    if (!(amount > 0)) return res.status(400).json({ error: '추가 결제 금액을 1원 이상 입력하세요.' });
    db.get(`SELECT * FROM product_orders WHERE id = ?`, [parentId], (e, ord) => {
        if (e || !ord) return res.status(404).json({ error: '원 주문을 찾을 수 없음' });
        if (ord.seller !== seller && !isAdminName(seller)) return res.status(403).json({ error: '본인 판매 주문만 추가 결제를 요청할 수 있습니다.' });
        if (['refunded', 'cancelled', 'rejected'].includes(ord.status)) return res.status(400).json({ error: '종료된 주문에는 추가 결제를 요청할 수 없습니다.' });
        const date = new Date().toLocaleString('ko-KR');
        let bi = {}; try { bi = JSON.parse(ord.buyer_info || '{}') || {}; } catch (_) {}
        const fd = { surchargeOf: Number(parentId), kind: 'surcharge', reason };
        // 추가 결제 의뢰서(캡처) HTML — 없으면 원 주문 bundle에 사유·금액을 덧붙인 간단본
        let bundle = captureHtml;
        if (!bundle) {
            bundle = `<!doctype html><html lang="ko"><head><meta charset="utf-8"><title>추가 결제 요청</title></head><body style="font-family:'Malgun Gothic',sans-serif;padding:20px;">`
                + `<h2 style="color:#b45309;">💳 추가 결제 요청 (원 주문 #${parentId})</h2>`
                + `<p>환자: <b>${(bi.patientName || bi.patient || '-')}</b> · 차트: ${(bi.chartNo || bi.chart || '-')}</p>`
                + `<p>사유: ${reason || '-'}</p><p style="font-size:20px;font-weight:900;color:#2563eb;">추가 결제 금액: ${amount.toLocaleString()}원</p></body></html>`;
        }
        db.run(`INSERT INTO product_orders (productId, buyer, seller, bundle_html, memo, form_data, buyer_info, status, amount, created_at, pay_method) VALUES (?, ?, ?, ?, ?, ?, ?, 'awaiting_payment', ?, ?, 'balance')`,
            [ord.productId, ord.buyer, seller, bundle, ('[추가 결제] ' + reason), JSON.stringify(fd), JSON.stringify(bi), amount, date],
            function (ie) {
                if (ie) return res.status(500).json({ error: ie.message });
                const newId = this.lastID;
                try { const fab = _orderChatFab(newId); if (fab) db.run(`UPDATE product_orders SET bundle_html = COALESCE(bundle_html,'') || ? WHERE id = ?`, [fab, newId], () => {}); } catch (_) {}
                // 원 주문 대화방 + 새 주문 대화방 모두에 안내
                try { _notifyOrderStatus(ord.buyer, seller, parentId, ord.status, `💳 [추가 결제 요청] 판매자가 추가 결제(${amount.toLocaleString()}원)를 요청했습니다.` + (reason ? ' 사유: ' + reason : '') + ` 구매목록/대화방에서 결제해 주세요. (추가주문 #${newId})`); } catch (_) {}
                try { _notifyOrderStatus(ord.buyer, seller, newId, 'awaiting_payment', `💳 [추가 결제] 원 주문 #${parentId}의 추가 결제 요청입니다. 결제 시 진행됩니다.`); } catch (_) {}
                try { sendPushToUser(ord.buyer, { title: '💳 추가 결제 요청', body: (reason || '판매자가 추가 결제를 요청했습니다.') + ' ' + amount.toLocaleString() + '원', data: { roomId: _orderRoomId(newId) } }); } catch (_) {}
                res.json({ success: true, orderId: newId, parentId: Number(parentId), amount });
            });
    });
});

// 📅 n영업일 전 시각(ISO) — 주말(토·일) 제외하고 하루씩 되돌아 카운트. 제4조 마(5영업일) 자동완결 기준.
function _businessDaysAgoISO(n) {
    const d = new Date(); let cnt = 0;
    while (cnt < n) { d.setDate(d.getDate() - 1); const w = d.getDay(); if (w !== 0 && w !== 6) cnt++; }
    return d.toISOString();
}
// 📅 기준일(ISO) + n영업일 후 날짜(ISO). 주말 제외. 정산예정일 계산용(제4조 바 3영업일 / 마 5영업일).
function _addBusinessDaysISO(baseISO, n) {
    if (!baseISO) return null;
    const d = new Date(baseISO); if (isNaN(d.getTime())) return null; let cnt = 0;
    while (cnt < n) { d.setDate(d.getDate() + 1); const w = d.getDay(); if (w !== 0 && w !== 6) cnt++; }
    return d.toISOString();
}
// 💰 정산예정일 = min(구매확정일+3영업일, 배송완료일+5영업일). 선도래일 반환(ISO). 둘 다 없으면 null.
function _settleDueISO(confirmedAt, deliveredAt) {
    const a = confirmedAt ? _addBusinessDaysISO(confirmedAt, 3) : null;
    const b = deliveredAt ? _addBusinessDaysISO(deliveredAt, 5) : null;
    if (a && b) return (a <= b) ? a : b;
    return a || b || null;
}
// 💰 [에스크로] 제4조 마: 배송완료(delivered) 후 5영업일 경과 에스크로 주문을 자동 confirmed 처리(구매자 미확정 시).
//  자금 이동 없음(정산 대기로 전환만). 1시간마다 실행 + 부팅 30초 후 1회.
function _autoConfirmSweep() {
    try {
        const cutoff = _businessDaysAgoISO(5);   // 제4조 마: 5영업일 경과
        db.all(`SELECT id, buyer, seller, delivered_at, own_mid FROM product_orders WHERE status='delivered' AND (escrow_held > 0 OR own_mid IS NOT NULL) AND settled = 0 AND delivered_at IS NOT NULL AND delivered_at <= ?`, [cutoff], (e, rows) => {
            if (e || !rows || !rows.length) return;
            const now = new Date(); const month = _kstMonth();   // 정산 귀속월(KST 기준)
            rows.forEach(r => db.run(`UPDATE product_orders SET status='confirmed', confirmed_at = ?, settle_month = ? WHERE id = ?`, [now.toISOString(), month, r.id], () => { _notifyOrderStatus(r.buyer, r.seller, r.id, 'confirmed', '🎉 [자동 완결] 상품서비스 제공 후 5영업일 경과로 자동 완결(구매확정) 처리되었습니다. ' + (r.own_mid ? '' : '완결 후 3영업일 이내에 수수료(2.7%)를 제외한 금액이 판매자에게 지급됩니다. ') + '이 대화방은 종료됩니다.'); _closeOrderRoom(r.id, r.buyer, r.seller); }));
            console.log(`[에스크로] 자동 완결(구매확정) ${rows.length}건 (5영업일 경과)`);
        });
    } catch (_) {}
}
setTimeout(_autoConfirmSweep, 30 * 1000);
setInterval(_autoConfirmSweep, 60 * 60 * 1000);

// 💸 [정산 자동 지급] 정산예정일(제4조: 구매확정+3영업일 / 배송완료+5영업일 중 선도래)이 도래한 확정·미정산 주문을
//   판매자 등록계좌로 자동 지급(_executeSettlement auto). 계좌 미등록 상점은 보류(에스크로 유지)하고 다음 주기에 재시도.
function _autoPayoutSweep() {
    try {
        if (!AUTO_PAYOUT_ENABLED) return;   // 💸 기본 OFF — 관리자가 켜야 자동 집행(끄면 수동 정산만).
        db.all(`SELECT id, seller, confirmed_at, delivered_at FROM product_orders WHERE status='confirmed' AND escrow_held>0 AND settled=0`, [], (e, rows) => {
            if (e || !rows || !rows.length) return;
            const nowMs = Date.now();
            const dueBySeller = {};   // seller -> [orderId...]
            rows.forEach(r => {
                const dueISO = _settleDueISO(r.confirmed_at, r.delivered_at);
                if (!dueISO) return;
                if (new Date(dueISO).getTime() <= nowMs) { (dueBySeller[r.seller] = dueBySeller[r.seller] || []).push(r.id); }
            });
            const sellers = Object.keys(dueBySeller);
            if (!sellers.length) return;
            sellers.forEach(seller => {
                _executeSettlement(seller, { orderIds: dueBySeller[seller], auto: true }, (err, out) => {
                    if (err) { if (err.code !== 'ACCOUNT_MISSING') console.warn('[정산 자동지급 실패]', seller, err.message); else console.log('[정산 자동지급 보류] 계좌 미등록:', seller); return; }
                    if (out && out.count) console.log(`[정산 자동지급] ${seller} ${out.count}건 ${out.payout.toLocaleString()}원 → 등록계좌`);
                });
            });
        });
    } catch (_) {}
}
setTimeout(_autoPayoutSweep, 45 * 1000);
setInterval(_autoPayoutSweep, 60 * 60 * 1000);

// 🚀 [v6] 단일 주문 조회 (orderId 기준; 채팅 카드 클릭 시 사용)
app.get('/api/order/:orderId', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    db.get(`SELECT * FROM product_orders WHERE id = ?`, [req.params.orderId], (err, row) => {
        if(err || !row) return res.status(404).json({ error: '주문 없음' });
        if (me !== row.buyer && me !== row.seller && !isAdminName(me)) return res.status(403).json({ error: '본인 주문만 조회할 수 있습니다.' });   // 🔐 당사자/관리자만
        // 🦷 리메이크/리페어 노출 판단용 상점 카테고리 포함
        db.get(`SELECT s.category AS cat FROM products p LEFT JOIN stores s ON p.storeId = s.id WHERE p.id = ?`, [row.productId], (e2, sr) => {
            row.storeCategory = (sr && sr.cat) || null;
            res.json(row);
        });
    });
});

app.get('/api/product/orders/:seller', (req, res) => {
    if (!requireSelfOrAdmin(req, res, req.params.seller)) return;   // 🔐 본인 판매 주문만
    db.all(`SELECT * FROM product_orders WHERE seller = ? ORDER BY id DESC LIMIT 100`, [req.params.seller], (err, rows) => res.json(rows || []));
});

// 🚀 [v7p+] 판매자에게 대기 중인 주문 개수 (5초마다 폴링) + 구매자에게 본인 pending 개수
app.get('/api/orders/pending/:userName', (req, res) => {
    const name = req.params.userName;
    db.all(
        `SELECT id, productId, buyer, seller, amount, memo, created_at,
                (SELECT name FROM products WHERE id = product_orders.productId) as productName
         FROM product_orders WHERE status = 'pending' AND (seller = ? OR buyer = ?) ORDER BY id DESC LIMIT 50`,
        [name, name],
        (err, rows) => {
            if(err) return res.status(500).json({ error: err.message });
            const list = rows || [];
            const asSeller = list.filter(o => o.seller === name);
            const asBuyer = list.filter(o => o.buyer === name);
            res.json({
                sellerPending: asSeller.length, sellerPendingOrders: asSeller,
                buyerPending: asBuyer.length, buyerPendingOrders: asBuyer
            });
        }
    );
});

// 🚀 [v7p4] 자신의 pending 주문 일괄 정리 (사용자가 수동으로 호출 — "내 화면의 알림 모두 끄기")
app.post('/api/orders/dismiss-all', (req, res) => {
    const userName = requireUser(req, res); if (!userName) return;   // 🔐 신원=토큰(본문 userName 무시)
    // 본인이 판매자인 pending 주문을 dismissed 상태로 변경 (실제 거절은 아니지만 알림에서 제외)
    db.run(
        `UPDATE product_orders SET status = 'dismissed' WHERE seller = ? AND status = 'pending'`,
        [userName],
        function(err) {
            if(err) return res.status(500).json({ error: err.message });
            res.json({ success: true, dismissed: this.changes });
        }
    );
});

// 🚀 [v7p4] 판매자가 자신에게 온 모든 주문 보기 (대기/승인/거절/취소 포함, 거래 상태 확인용)
app.get('/api/orders/seller/:seller', (req, res) => {
    if (!requireSelfOrAdmin(req, res, req.params.seller)) return;   // 🔐 본인 판매 주문 목록만
    const seller = req.params.seller;
    db.all(
        `SELECT po.*,
                (SELECT name FROM products WHERE id = po.productId) as productName
         FROM product_orders po WHERE seller = ? ORDER BY id DESC LIMIT 200`,
        [seller],
        (err, rows) => err ? res.status(500).json({ error: err.message }) : res.json(rows || [])
    );
});

// 🛒 구매자가 자신이 보낸 모든 주문 보기(판매자용과 대칭) — 결제 전(pending/awaiting_payment) 주문도 각 건별로 포함. 주문 탭이 결제 전부터 건별 표시하도록.
app.get('/api/orders/buyer/:buyer', (req, res) => {
    if (!requireSelfOrAdmin(req, res, req.params.buyer)) return;   // 🔐 본인 구매 주문 목록만
    const buyer = req.params.buyer;
    db.all(
        `SELECT po.*,
                (SELECT name FROM products WHERE id = po.productId) as productName
         FROM product_orders po WHERE buyer = ? ORDER BY id DESC LIMIT 200`,
        [buyer],
        (err, rows) => err ? res.status(500).json({ error: err.message }) : res.json(rows || [])
    );
});

// 🚀 [v7p3] 상품 리뷰 등록 (구매 완료 시)
app.post('/api/review/submit', (req, res) => {
    const buyer = requireUser(req, res); if (!buyer) return;   // 🔐 신원=토큰(본문 buyer 무시)
    const { productId, seller, rating, review_text, skipped } = req.body;
    if(!productId) return res.status(400).json({ error: 'productId 필수' });
    const r = Math.max(1, Math.min(5, Number(rating) || 3));
    const now = new Date().toISOString();
    // 같은 구매자가 같은 상품에 이미 리뷰 작성했는지 확인 — 중복 허용 X
    db.get(`SELECT id FROM product_reviews WHERE productId = ? AND buyer = ?`, [productId, buyer], (gerr, existing) => {
        if(existing) {
            // 업데이트
            db.run(`UPDATE product_reviews SET rating = ?, review_text = ?, skipped = ?, created_at = ? WHERE id = ?`,
                [r, review_text || '', skipped ? 1 : 0, now, existing.id],
                (uerr) => uerr ? res.status(500).json({ error: uerr.message }) : res.json({ ok: true, updated: true })
            );
        } else {
            db.run(`INSERT INTO product_reviews (productId, buyer, seller, rating, review_text, skipped, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
                [productId, buyer, seller || null, r, review_text || '', skipped ? 1 : 0, now],
                function(ierr) { ierr ? res.status(500).json({ error: ierr.message }) : res.json({ ok: true, id: this.lastID }); }
            );
        }
    });
});

// 🚀 [v7p3] 상품의 리뷰 목록 + 평균 별점 조회
app.get('/api/reviews/:productId', (req, res) => {
    const pid = req.params.productId;
    db.all(`SELECT * FROM product_reviews WHERE productId = ? ORDER BY id DESC LIMIT 100`, [pid], (err, rows) => {
        if(err) return res.status(500).json({ error: err.message });
        const list = rows || [];
        const total = list.length;
        const sum = list.reduce((s, r) => s + (Number(r.rating) || 0), 0);
        const avg = total > 0 ? (sum / total).toFixed(2) : null;
        res.json({ reviews: list, total, average: avg ? Number(avg) : null });
    });
});

// 🚀 [v7p3] 여러 상품의 평점 일괄 조회 (마켓 그리드용)
app.post('/api/reviews/summary', (req, res) => {
    const ids = req.body.productIds || [];
    if(!Array.isArray(ids) || ids.length === 0) return res.json({});
    const placeholders = ids.map(() => '?').join(',');
    db.all(
        `SELECT productId, AVG(rating) as avg_rating, COUNT(*) as count FROM product_reviews WHERE productId IN (${placeholders}) GROUP BY productId`,
        ids,
        (err, rows) => {
            if(err) return res.status(500).json({ error: err.message });
            const m = {};
            (rows || []).forEach(r => { m[r.productId] = { average: Number(Number(r.avg_rating).toFixed(2)), count: r.count }; });
            res.json(m);
        }
    );
});

// 🚀 [v6] 채팅방 메타 upsert (주문 채팅방 생성/업데이트)
app.post('/api/chat-room/upsert', (req, res) => {
    const me = requireUser(req, res); if (!me) return;   // 🔐 로그인 필수
    const { roomId, type, buyer, seller, storeId, storeName, lastProductId, lastProductName } = req.body;
    const now = new Date().toISOString();
    db.get(`SELECT id, buyer, seller FROM chat_rooms WHERE roomId = ?`, [roomId], (err, row) => {
        if(row) {
            // 🔐 기존 방: 저장된 참가자(buyer/seller)만 수정 가능(참가자 하이재킹 차단). 참가자 필드는 갱신하지 않음.
            if (me !== row.buyer && me !== row.seller && !isAdminName(me)) return res.status(403).json({ error: '본인이 참여한 대화방만 수정할 수 있습니다.' });
            _setOrderRoom(roomId, row.buyer, row.seller);
            db.run(`UPDATE chat_rooms SET storeName = COALESCE(?, storeName), lastProductId = ?, lastProductName = ?, updated_at = ?, ended = 0 WHERE roomId = ?`,
                [storeName, lastProductId || null, lastProductName || null, now, roomId],
                () => res.json({ success: true, updated: true }));
        } else {
            // 🔐 신규 방: 생성자는 반드시 참가자(buyer 또는 seller) 중 하나여야 함.
            if (me !== buyer && me !== seller && !isAdminName(me)) return res.status(403).json({ error: '본인이 참여한 대화방만 생성할 수 있습니다.' });
            _setOrderRoom(roomId, buyer, seller);   // 💬 주문방 참가자 캐시(소켓 전송용)
            db.run(`INSERT INTO chat_rooms (roomId, type, buyer, seller, storeId, storeName, lastProductId, lastProductName, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
                [roomId, type || 'order', buyer, seller, storeId || null, storeName || null, lastProductId || null, lastProductName || null, now, now],
                () => res.json({ success: true, created: true }));
        }
    });
});

// 🚀 [v6] 사용자의 채팅방 메타 일괄 조회 (양측 동기화 정보)
app.get('/api/chat-rooms/:user', (req, res) => {
    if (!requireSelfOrAdmin(req, res, req.params.user)) return;   // 🔐 본인 대화방 메타만
    const user = req.params.user;
    db.all(`SELECT * FROM chat_rooms WHERE (buyer = ? OR seller = ?) AND ended = 0 ORDER BY updated_at DESC`, [user, user], (err, rows) => {
        res.json(rows || []);
    });
});

// 🚀 [v6] 채팅방 나가기 — order 타입은 양측 동시 종료
app.post('/api/chat-room/leave', (req, res) => {
    const user = requireUser(req, res); if (!user) return;   // 🔐 신원=토큰(본문 user 무시)
    const { roomId } = req.body;
    db.get(`SELECT * FROM chat_rooms WHERE roomId = ?`, [roomId], (err, row) => {
        if(!row) {
            // 메타 없는 일반 친구 채팅 — 그냥 friends 삭제
            return res.json({ success: true, deleted: 'friend-only' });
        }
        // 🔐 참가자(또는 관리자)만 나가기 가능 — 타인이 주문방을 강제 종료하는 것 차단.
        if (user !== row.buyer && user !== row.seller && !isAdminName(user)) return res.status(403).json({ error: '참여한 대화방만 나갈 수 있습니다.' });
        if(row.type === 'order') {
            // 주문 대화방: 한쪽이 나가면 양측 종료
            db.serialize(() => {
                db.run(`UPDATE chat_rooms SET ended = 1, updated_at = ? WHERE roomId = ?`, [new Date().toISOString(), roomId]);
                // 양측 friends에서 서로 제거
                db.run(`DELETE FROM friends WHERE (userName = ? AND friendName = ?) OR (userName = ? AND friendName = ?)`,
                    [row.buyer, row.seller, row.seller, row.buyer], () => {
                    res.json({ success: true, type: 'order', endedBothSides: true });
                });
            });
        } else {
            // 일반 친구 채팅: 본인 쪽만 friends 삭제
            const other = row.buyer === user ? row.seller : row.buyer;
            db.run(`DELETE FROM friends WHERE userName = ? AND friendName = ?`, [user, other], () => {
                res.json({ success: true, type: 'normal' });
            });
        }
    });
});

// 🚀 [v6] 통합 사용자/상점 검색 (ID/실명/전화번호/브랜드명)
app.get('/api/search/users-and-stores', (req, res) => {
    const q = (req.query.q || '').toLowerCase().trim();
    if(!q) return res.json({ users: [], stores: [] });
    const like = `%${q}%`;
    db.all(`SELECT name, realname, profilePic FROM users WHERE LOWER(name) LIKE ? OR LOWER(realname) LIKE ? OR phone LIKE ? LIMIT 20`, [like, like, like], (err, users) => {
        db.all(`SELECT id, name, owner, logo, category, description FROM stores WHERE status = 'active' AND LOWER(name) LIKE ? LIMIT 20`, [like], (err2, stores) => {
            res.json({ users: users || [], stores: stores || [] });
        });
    });
});

app.get('/api/products', (req, res) => { db.all(`SELECT * FROM products ORDER BY id DESC`, [], (err, rows) => res.json(rows || [])); });
app.get('/api/products/active', (req, res) => { db.all(`SELECT p.* FROM products p JOIN stores s ON p.storeId = s.id WHERE s.status = 'active' AND p.storeId NOT LIKE 'room_msg_%' ORDER BY p.id DESC`, [], (err, rows) => res.json(rows || [])); });
app.get('/api/product/detail/:id', (req, res) => { db.get(`SELECT p.*, s.category AS storeCategory, IFNULL(s.admin_managed,0) AS storeManaged FROM products p LEFT JOIN stores s ON p.storeId = s.id WHERE p.id = ?`, [req.params.id], (err, row) => res.json(row || {})); });
app.post('/api/product/edit', (req, res) => {
    const me = requireUser(req, res); if (!me) return;   // ★신원=토큰
    const b = req.body || {};
    db.get(`SELECT seller FROM products WHERE id = ?`, [b.id], (e, prod) => {
        if (e || !prod) return res.status(404).json({ error: '상품을 찾을 수 없습니다.' });
        if (prod.seller !== me && !isAdminName(me)) return res.status(403).json({ error: '본인 상품만 수정할 수 있습니다.' });
        // 제공된 필드만 갱신(COALESCE) — 썸네일만 바꿀 때 이름/설명이 지워지지 않도록.
        db.run(`UPDATE products SET name = COALESCE(?, name), description = COALESCE(?, description), stream_time = COALESCE(?, stream_time), stream_unit = COALESCE(?, stream_unit), price_stream = COALESCE(?, price_stream), price_original = COALESCE(?, price_original), thumbnail = COALESCE(?, thumbnail) WHERE id = ?`,
            [ b.name != null ? b.name : null, b.description != null ? b.description : null,
              b.stream_time != null ? (Number(b.stream_time)||0) : null, b.stream_unit != null ? b.stream_unit : null,
              b.price_stream != null ? (Number(b.price_stream)||0) : null, b.price_original != null ? (Number(b.price_original)||0) : null,
              b.thumbnail != null ? b.thumbnail : null, b.id ],
            () => res.json({ success: true }));
    });
});

app.post('/api/admin/product/delete', (req, res) => { 
    if(!requireAdmin(req,res)) return;
    db.run(`DELETE FROM products WHERE id = ?`, [req.body.id], () => res.json({ success: true })); 
});
// 🚀 [v8+] Admin이 임의 상점을 강제 폐쇄 (소유자 무관)
app.post('/api/admin/store/delete', (req, res) => {
    if(!requireAdmin(req,res)) return;
    db.serialize(() => {
        db.run(`DELETE FROM products WHERE storeId = ?`, [req.body.id]);
        db.run(`DELETE FROM stores WHERE id = ?`, [req.body.id], () => res.json({ success: true }));
    });
});
app.post('/api/product/delete', (req, res) => {
    const me = requireUser(req, res); if (!me) return;   // ★신원=토큰
    db.get(`SELECT seller FROM products WHERE id = ?`, [req.body.id], (e, prod) => {
        if (e || !prod) return res.status(404).json({ error: '상품을 찾을 수 없습니다.' });
        if (prod.seller !== me && !isAdminName(me)) return res.status(403).json({ error: '본인 상품만 삭제할 수 있습니다.' });
        db.run(`DELETE FROM products WHERE id = ?`, [req.body.id], () => res.json({ success: true }));
    });
});

app.post('/api/buy', (req, res) => {
    const buyer = requireUser(req, res); if (!buyer) return;   // ★신원=토큰
    let amount = Number(req.body.amount) || 0; const pType = req.body.purchaseType; const rawDate = new Date().toISOString();
    const seller = req.body.seller;
    const payMethod = 'card';   // 💳 카드 전용(잔액 폐지)
    if (!seller) return res.status(400).json({ error: '판매자 정보가 없습니다.' });
    // 🔒 금액 서버검증: 일반 상품은 서버 상품가로 강제(클라이언트 1원 결제 방지). rx 의뢰서는 재견적 금액 유지. 미등록 productId면 전송값 사용.
    db.get(`SELECT rx_form, price_original, price_stream FROM products WHERE id = ?`, [req.body.productId], (pe, prod) => {
        if (pe) return res.status(500).json({ error: pe.message });
        if (prod && !prod.rx_form) {
            amount = (pType === 'stream') ? (Number(prod.price_stream) || Number(prod.price_original) || 0)
                                          : (Number(prod.price_original) || Number(prod.price_stream) || 0);
        }
        if (amount <= 0) return res.status(400).json({ error: '결제 금액이 올바르지 않습니다.' });
    db.get(`SELECT name FROM users WHERE name = ?`, [seller], (se, sRow) => {
        if (se) return res.status(500).json({ error: se.message });
        if (!sRow) return res.status(404).json({ error: '판매자를 찾을 수 없습니다.' });
        const dateStr = new Date().toLocaleString('ko-KR');
        const _insertTx = (pgApproval, pg) => {
            db.run(`INSERT INTO transactions (buyer, seller, productId, productName, amount, purchaseType, rawDate, date, pay_method, pg_approval, pg_tid, own_mid, pg_moid) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
                [buyer, seller, req.body.productId, req.body.productName, amount, pType, rawDate, dateStr, payMethod, pgApproval || null, pg ? pg.tid : null, pg ? pg.own_mid : null, pg ? pg.moid : null],
                () => res.json({ success: true, payMethod, approvalNo: pgApproval || null }));
        };
        // 💳 카드 전용(잔액 폐지). KICC면 pgMoid 검증, mock이면 그대로 승인. 외부 카드 자금 → 판매자 입금(구매자 미차감).
        _consumePgPayment(req.body.pgMoid, buyer, amount, (pe, pg) => {
            if (pe) return res.status(400).json({ error: '카드 결제 검증 실패: ' + pe.message });
            const pgApproval = pg ? (pg.approvalNo || null) : ('PGMOCK-' + Date.now());
            _tx(() => {
                db.run('BEGIN IMMEDIATE');
                db.run(`UPDATE users SET balance = balance + ? WHERE name = ?`, [pg && pg.own_mid ? 0 : amount, seller], function (ue) {
                    if (ue) { db.run('ROLLBACK'); return res.status(500).json({ error: ue.message }); }
                    db.run('COMMIT', () => _insertTx(pgApproval, pg));
                });
            });
        }, [seller]);
    });
    });
});

// 🚀 장바구니 일괄 결제 — 한 번에 결제하되 거래내역에는 개별 상품 단위로 기록 (환불 가능)
app.post('/api/buy/cart', (req, res) => {
    const buyer = requireUser(req, res); if (!buyer) return;   // ★신원=토큰
    const { items } = req.body; // items: [{productId, productName, seller, amount, purchaseType}]
    if(!Array.isArray(items) || items.length === 0) return res.status(400).json({ error: "장바구니가 비어있습니다." });
    const payMethod = 'card';   // 💳 카드 전용(잔액 폐지)
    // 판매자 정보 필수
    for (const it of items) {
        if (!it.seller) return res.status(400).json({ error: '판매자 정보가 없는 상품이 있습니다.' });
    }
    // 🔒 금액 서버검증: 상품가를 서버에서 조회해 일반 상품 금액을 서버가로 덮어씀(1원 결제 방지). rx 의뢰서/미등록 productId는 전송값 유지.
    const _pids = [...new Set(items.map(i => i.productId).filter(Boolean))];
    const _afterPrice = () => {
        for (const it of items) {
            if ((Number(it.amount) || 0) <= 0) return res.status(400).json({ error: '결제 금액이 올바르지 않은 상품이 있습니다.' });
        }
        const total = items.reduce((s, i) => s + (Number(i.amount) || 0), 0);
        // 같은 판매자에게 가는 금액들을 합산해서 한 번에 잔액 처리
        const sellerSums = {};
        items.forEach(i => { sellerSums[i.seller] = (sellerSums[i.seller] || 0) + Number(i.amount); });
        const sellers = Object.keys(sellerSums);
        // 판매자 존재 검증
        db.all(`SELECT name FROM users WHERE name IN (${sellers.map(() => '?').join(',')})`, sellers, (se, srows) => {
        if (se) return res.status(500).json({ error: se.message });
        const found = new Set((srows || []).map(r => r.name));
        if (sellers.some(s => !found.has(s))) return res.status(404).json({ error: '존재하지 않는 판매자가 포함되어 있습니다.' });
        const now = new Date(); const dateStr = now.toLocaleString('ko-KR');
        // 💳 카드 전용(잔액 폐지). KICC면 pgMoid(총액) 검증, mock이면 그대로 승인.
        _consumePgPayment(req.body.pgMoid, buyer, total, (pe, pg) => {
            if (pe) return res.status(400).json({ error: '카드 결제 검증 실패: ' + pe.message });
            const pgApproval = pg ? (pg.approvalNo || null) : ('PGMOCK-' + Date.now());
            const _recordTxs = () => {
                items.forEach((it, idx) => {
                    const itemRaw = new Date(now.getTime() + idx).toISOString();
                    db.run(`INSERT INTO transactions (buyer, seller, productId, productName, amount, purchaseType, rawDate, date, pay_method, pg_approval, pg_tid, own_mid, pg_moid) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'card', ?, ?, ?, ?)`,
                        [buyer, it.seller, it.productId, it.productName, Number(it.amount) || 0, it.purchaseType || 'original', itemRaw, dateStr, pgApproval, pg ? pg.tid : null, pg ? pg.own_mid : null, pg ? pg.moid : null],
                        function (e) { if (idx === items.length - 1) res.json({ success: true, count: items.length, total, payMethod: 'card', approvalNo: pgApproval }); });
                });
            };
            _tx(() => {
                db.run('BEGIN IMMEDIATE');
                for (const s of sellers) db.run(`UPDATE users SET balance = balance + ? WHERE name = ?`, [pg && pg.own_mid ? 0 : sellerSums[s], s]);
                db.run('COMMIT', () => _recordTxs());
            });
        }, sellers);
        });
    };
    if (!_pids.length) return _afterPrice();
    db.all(`SELECT id, rx_form, price_original, price_stream FROM products WHERE id IN (${_pids.map(() => '?').join(',')})`, _pids, (pe, prows) => {
        const pm = {}; (prows || []).forEach(p => pm[p.id] = p);
        for (const it of items) {
            const prod = pm[it.productId];
            if (prod && !prod.rx_form) {
                it.amount = (it.purchaseType === 'stream') ? (Number(prod.price_stream) || Number(prod.price_original) || 0)
                                                            : (Number(prod.price_original) || Number(prod.price_stream) || 0);
            }
        }
        _afterPrice();
    });
});

function generateECCInverseSignature(checkId, secretKey, amount) {
    try {
        const hash = crypto.createHash('sha256').update(`${checkId}:${secretKey}:${amount}`).digest('hex');
        let inverseHex = ''; for (let i=0; i<hash.length; i++) inverseHex += (15 - parseInt(hash[i], 16)).toString(16);
        const sign = crypto.createSign('SHA256'); sign.update(inverseHex); return sign.sign(privateKey, 'hex');
    } catch(e){return '';}
}

// ⛔ [폐지] 보안수표(QR) 발행 — 완전 종료.
app.post('/api/check/issue', (req, res) => {
    return res.status(410).json({ error: '보안수표(QR) 기능은 종료되었습니다.' });
    // eslint-disable-next-line no-unreachable
    const issuer = requireUser(req, res); if (!issuer) return;   // ★신원=토큰(본문 issuer 무시)
    const amount = Number(req.body.amount) || 0;
    if (amount <= 0) return res.status(400).json({ error: '발행 금액이 올바르지 않습니다.' });
    const checkId = 'META_QR_' + Date.now(); const secretKey = Math.floor(100000 + Math.random() * 900000).toString();
    const signature = generateECCInverseSignature(checkId, secretKey, amount); const date = new Date().toLocaleString('ko-KR'); const rawDate = new Date().toISOString();
    // 원자적 조건부 차감(잔액 부족 시 발행 안 됨)
    _tx(() => {
        db.run('BEGIN IMMEDIATE');
        db.run(`UPDATE users SET balance = balance - ? WHERE name = ? AND balance >= ?`, [amount, issuer, amount], function(ue) {
            if (ue) { db.run('ROLLBACK'); return res.status(500).json({ error: ue.message }); }
            if (this.changes === 0) { db.run('ROLLBACK'); return res.status(400).json({ error: '발행 한도 초과' }); }
            db.run(`INSERT INTO qr_checks (id, amount, issuer, secretKey, eccSignature, is_used, date) VALUES (?, ?, ?, ?, ?, 0, ?)`, [checkId, amount, issuer, secretKey, signature, date]);
            db.run(`INSERT INTO transactions (buyer, seller, productName, amount, rawDate, date) VALUES (?, ?, ?, ?, ?, ?)`, [issuer, 'Alpha K(Root)', '보안 수표 발행', amount, rawDate, date]);
            db.run('COMMIT', () => res.json({ success: true, checkId, secretKey, signature }));
        });
    });
});

// ⛔ [폐지] 보안수표(QR) 회수 — 완전 종료.
app.post('/api/check/redeem', (req, res) => {
    return res.status(410).json({ error: '보안수표(QR) 기능은 종료되었습니다.' });
    // eslint-disable-next-line no-unreachable
    const redeemer = requireUser(req, res); if (!redeemer) return;   // ★신원=토큰(본문 redeemer 무시)
    const { checkId, secretKey } = req.body;
    let query = `SELECT * FROM qr_checks WHERE id = ? AND is_used = 0`; let params = [checkId];
    if (secretKey && !checkId) { query = `SELECT * FROM qr_checks WHERE secretKey = ? AND is_used = 0`; params = [secretKey]; }
    db.get(query, params, (err, row) => {
        if (!row) return res.status(404).json({ error: "이미 회수되었거나 무효한 핀입니다." });
        const date = new Date().toLocaleString('ko-KR'); const rawDate = new Date().toISOString();
        // 원자적 회수: is_used 조건부 플립으로 이중 회수 차단
        _tx(() => {
            db.run('BEGIN IMMEDIATE');
            db.run(`UPDATE qr_checks SET is_used = 1 WHERE id = ? AND is_used = 0`, [row.id], function(ue) {
                if (ue) { db.run('ROLLBACK'); return res.status(500).json({ error: ue.message }); }
                if (this.changes === 0) { db.run('ROLLBACK'); return res.status(400).json({ error: '이미 회수된 핀입니다.' }); }
                db.run(`UPDATE users SET balance = balance + ? WHERE name = ?`, [row.amount, redeemer]);
                db.run(`INSERT INTO transactions (buyer, seller, productName, amount, rawDate, date) VALUES (?, ?, ?, ?, ?, ?)`, ['Alpha K(Root)', redeemer, '보안 수표 환원 충전', row.amount, rawDate, date]);
                db.run('COMMIT', () => res.json({ success: true, amount: row.amount }));
            });
        });
    });
});

app.post('/api/favorite/toggle', (req, res) => {
    const userName = requireUser(req, res); if (!userName) return;   // 🔐 신원=토큰(본문 userName 무시)
    db.get(`SELECT * FROM favorite_stores WHERE userName = ? AND targetStore = ?`, [userName, req.body.targetStore], (err, row) => {
        if(row) { db.run(`DELETE FROM favorite_stores WHERE id = ?`, [row.id], () => res.json({ success: true })); }
        else { db.run(`INSERT INTO favorite_stores (userName, targetStore) VALUES (?, ?)`, [userName, req.body.targetStore], () => res.json({ success: true })); }
    });
});
app.get('/api/favorites/:userName', (req, res) => { db.all(`SELECT targetStore FROM favorite_stores WHERE userName = ?`, [req.params.userName], (err, rows) => res.json(rows ? rows.map(r => r.targetStore) : [])); });

// 🦷 [기공소] 상점 보철 품목/수가 조회·저장(상세 의뢰서 취급 품목·자동 수가)
app.get('/api/store/rx-items/:storeId', (req, res) => {
    db.get(`SELECT id, name, category, rx_items FROM stores WHERE id = ?`, [req.params.storeId], (e, row) => {
        if (!row) return res.json({ storeId: req.params.storeId, storeName: '', items: [] });
        let items = []; try { items = row.rx_items ? JSON.parse(row.rx_items) : []; } catch (_) {}
        if ((!items || !items.length) && row.category === 'dental_lab') items = _defaultRxItems();
        res.json({ storeId: row.id, storeName: row.name, category: row.category, items });
    });
});
app.post('/api/store/rx-items', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    const { storeId, items } = req.body || {};
    if (!storeId) return res.status(400).json({ error: 'storeId 필요' });
    db.get(`SELECT owner FROM stores WHERE id = ?`, [storeId], (e, row) => {
        if (!row) return res.status(404).json({ error: '상점을 찾을 수 없음' });
        if (row.owner !== me && !isAdminName(me)) return res.status(403).json({ error: '상점 주인만 수정할 수 있습니다.' });
        const arr = Array.isArray(items) ? items.slice(0, 500).map(it => ({ tab:String(it.tab||'general'), category:String(it.category||''), name:String(it.name||''), price:_n(it.price), pontic:_n(it.pontic), pub:(it.pub===undefined?true:!!it.pub) })).filter(x => x.name) : [];
        db.run(`UPDATE stores SET rx_items = ? WHERE id = ?`, [JSON.stringify(arr), storeId], (ue) => ue ? res.status(500).json({ error: ue.message }) : res.json({ success: true, count: arr.length }));
    });
});
// ⚡ 채팅 히스토리: 최근 N개만 반환(무제한 SELECT + base64 첨부 전송으로 인한 로딩 지연 해결). before 커서로 이전 대화 더보기.
// 💬 대화방 '나간(완료)' 상태 — 주문 묶음 HTML의 대화방 버튼이 "나간 대화방"을 표시할 때 사용(거래완료=ended/확정/취소).
app.get('/api/chat/room-left', (req, res) => {
    const roomId = String(req.query.roomId || '');
    res.setHeader('Access-Control-Allow-Origin', '*');   // 다운로드된 묶음 파일이 file://에서도 조회할 수 있게
    if (!roomId) return res.json({ left: false });
    if (roomId.startsWith('room_ord_')) {
        const orderId = roomId.replace('room_ord_', '');
        db.get(`SELECT ended FROM chat_rooms WHERE roomId = ?`, [roomId], (e, row) => {
            if (row && row.ended) return res.json({ left: true });
            db.get(`SELECT status FROM product_orders WHERE id = ?`, [orderId], (e2, o) => {
                const st = o && o.status;
                res.json({ left: (st === 'confirmed' || st === 'completed' || st === 'done' || st === 'cancelled' || st === 'refunded') });
            });
        });
        return;
    }
    db.get(`SELECT ended FROM chat_rooms WHERE roomId = ?`, [roomId], (e, row) => res.json({ left: !!(row && row.ended) }));
});
app.get('/api/chat/:roomId', (req, res) => {
    const me = requireUser(req, res); if (!me) return;   // 🔐 로그인 필수
    const roomId = String(req.params.roomId);
    const _serve = () => {
        const lim = Math.min(Number(req.query.limit) || 40, 100);
        const before = req.query.before ? Number(req.query.before) : null;
        const where = before ? `roomId = ? AND id < ?` : `roomId = ?`;
        const params = before ? [roomId, before] : [roomId];
        db.all(`SELECT * FROM (SELECT id, roomId, sender, senderPic, message, date, created_at FROM chats WHERE ${where} ORDER BY id DESC LIMIT ${lim}) ORDER BY id ASC`, params, (err, rows) => res.json(rows || []));
    };
    // 🔐 참가자만 열람. room_ord_는 chat_rooms의 buyer/seller, room_msg_는 roomId에 포함된 두 이름.
    if (isAdminName(me)) return _serve();
    if (roomId.startsWith('room_ord_')) {
        db.get(`SELECT buyer, seller FROM chat_rooms WHERE roomId = ?`, [roomId], (e, row) => {
            if (!row || (me !== row.buyer && me !== row.seller)) return res.status(403).json({ error: '참여한 대화방만 열람할 수 있습니다.' });
            _serve();
        });
    } else {
        const parts = roomId.replace('room_msg_', '').split('_').filter(Boolean);
        if (!parts.includes(me)) return res.status(403).json({ error: '참여한 대화방만 열람할 수 있습니다.' });
        _serve();
    }
});

// 🔎 주문 대화방 메시지 '본문' 검색 — 내가 참여한 room_ord_ 중 메시지에 q가 포함된 주문id 목록 반환(통합검색 심화, 참여자 범위만 → 개인정보 보호)
app.get('/api/chat/search-orders', (req, res) => {
    const me = requireUser(req, res); if (!me) return;   // 🔐 로그인 필수
    const q = String(req.query.q || '').trim();
    if (q.length < 2) return res.json({ orderIds: [] });
    const like = '%' + q.replace(/[%_\\]/g, m => '\\' + m) + '%';
    const where = isAdminName(me) ? `c.roomId LIKE 'room_ord_%'` : `c.roomId LIKE 'room_ord_%' AND (r.buyer = ? OR r.seller = ?)`;
    const params = isAdminName(me) ? [like] : [me, me, like];
    db.all(`SELECT DISTINCT c.roomId AS roomId
            FROM chats c JOIN chat_rooms r ON r.roomId = c.roomId
            WHERE ${where} AND c.message LIKE ? ESCAPE '\\'
            LIMIT 300`, params, (e, rows) => {
        if (e) return res.status(500).json({ error: e.message });
        const ids = (rows || []).map(r => String(r.roomId || '').replace('room_ord_', '')).filter(Boolean);
        res.json({ orderIds: ids });
    });
});

// 💬 채팅 첨부 업로드 — 파일을 로컬 디스크에 저장하고 접근 URL 반환(메시지에 URL만 담아 재전송 방지)
app.post('/api/chat/attach', (req, res) => {
    const me = requireUser(req, res); if (!me) return;   // 🔐 로그인 필수(무인증 업로드 차단)
    try {
        const { filename, dataBase64 } = req.body || {};
        if (!dataBase64) return res.status(400).json({ error: '데이터가 없습니다.' });
        const buf = Buffer.from(String(dataBase64), 'base64');
        if (!buf.length) return res.status(400).json({ error: '빈 파일입니다.' });
        if (buf.length > 300 * 1024 * 1024) return res.status(413).json({ error: '파일이 너무 큽니다(300MB 초과).' });
        let ext = path.extname(String(filename || '')).slice(0, 12).replace(/[^.\w]/g, '');
        if (!ext) ext = '.bin';
        const safe = 'att_' + Date.now() + '_' + crypto.randomBytes(8).toString('hex') + ext;
        // ☁️ R2 설정 시 R2로 업로드(무료 egress). 실패하면 로컬 디스크로 폴백.
        if (_r2) {
            const { PutObjectCommand } = require('@aws-sdk/client-s3');
            const ct = (req.body && req.body.mime) || _mimeFromExt(ext);
            _r2.client.send(new PutObjectCommand({ Bucket: _r2.bucket, Key: safe, Body: buf, ContentType: ct }))
                .then(() => { _markR2Transient(safe); res.json({ success: true, url: _r2.publicBase + '/' + safe, size: buf.length, store: 'r2' }); })
                .catch((err) => {
                    console.warn('R2 업로드 실패 → 로컬 폴백:', err && err.message);
                    try { fs.writeFileSync(path.join(CHAT_UPLOAD_DIR, safe), buf); res.json({ success: true, url: _shareBaseUrl(req) + '/chat-files/' + safe, size: buf.length, store: 'local-fallback' }); }
                    catch (e2) { res.status(500).json({ error: (err && err.message) || 'R2 업로드 실패' }); }
                });
            return;
        }
        fs.writeFileSync(path.join(CHAT_UPLOAD_DIR, safe), buf);
        const url = _shareBaseUrl(req) + '/chat-files/' + safe;
        res.json({ success: true, url, size: buf.length });
    } catch (e) { res.status(500).json({ error: (e && e.message) || '업로드 실패' }); }
});

// 🚀 [v5] 내 구매 목록 (구매자 관점, 상품 메타 + 환불 상태 JOIN)
app.get('/api/purchases/:buyer', async (req, res) => {
    if (!requireSelfOrAdmin(req, res, req.params.buyer)) return;   // 🔐 본인 구매내역만
    const buyer = req.params.buyer;
    try {
        // 자산 거래만 (환불/보너스/수표 발행 등 제외)
        const txs = await new Promise(r => db.all(
            `SELECT t.id as txId, t.buyer, t.seller, t.productId, t.productName, t.amount, t.purchaseType, t.date, t.rawDate, t.refunded,
                    p.thumbnail, p.is_package, p.package_data, p.description as product_description,
                    p.encryptedPayload, p.stream_time, p.stream_unit, p.price_stream, p.price_original, p.storeId,
                    (SELECT status FROM refund_requests WHERE txId = t.id ORDER BY id DESC LIMIT 1) as refundStatus,
                    (SELECT id FROM refund_requests WHERE txId = t.id ORDER BY id DESC LIMIT 1) as refundRequestId
             FROM transactions t
             LEFT JOIN products p ON t.productId = p.id
             WHERE t.buyer = ?
               AND t.purchaseType IS NOT NULL
               AND t.purchaseType != 'refund'
               AND t.purchaseType != 'signup_bonus'
               AND t.productId IS NOT NULL
             ORDER BY t.id DESC`,
            [buyer],
            (e, rows) => r(rows || [])
        ));

        // 각 구매에 연관된 주문서(product_orders) — ★N+1 제거★: 한 번에 조회 후 productId별 최신 주문 매핑(구매내역 로딩 가속)
        const orders = await new Promise(r => db.all(
            `SELECT id, productId, bundle_html, memo, form_data, created_at, courier, tracking, status, amount FROM product_orders WHERE buyer = ? ORDER BY id DESC`,
            [buyer], (e, rows) => r(rows || [])
        ));
        const orderByPid = {};
        for(const o of orders) { if(!orderByPid[o.productId]) orderByPid[o.productId] = o; }   // id DESC → 첫 항목이 최신
        for(let t of txs) {
            const order = orderByPid[t.productId];
            if(order) {
                t.orderId = order.id;
                t.orderMemo = order.memo;
                t.orderFormData = order.form_data;
                t.orderCreatedAt = order.created_at;
                t.hasBundle = !!order.bundle_html;
                t.courier = order.courier; t.tracking = order.tracking; t.orderStatus = order.status;   // 🚚 배송조회용
                t.orderAmount = order.amount;
                // 💰 결제 전(awaiting_payment/pending) 주문은 '확정 금액(order.amount)'을 표시·결제에 사용 — 거래금액(t.amount)은 미확정/과거값일 수 있어 혼선(예: 1111 vs 10000) 방지.
                if (['awaiting_payment', 'pending'].includes(order.status) && Number(order.amount) > 0) t.amount = order.amount;
            }
        }
        res.json(txs);
    } catch(e) {
        res.status(500).json({ error: e.message });
    }
});

// 🚀 [v5] 특정 주문의 bundle_html 만 가져오기 (재다운로드용)
app.get('/api/order/bundle/:orderId', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    db.get(`SELECT bundle_html, productId, buyer, seller, patientKey FROM product_orders WHERE id = ?`, [req.params.orderId], (err, row) => {
        if(err || !row) return res.status(404).json({ error: '주문을 찾을 수 없음' });
        if (me !== row.buyer && me !== row.seller && !isAdminName(me)) return res.status(403).json({ error: '본인 주문만 조회할 수 있습니다.' });   // 🔐 당사자/관리자만
        res.json(row);
    });
});

app.get('/api/transactions/:name', async (req, res) => {
    if (!requireSelfOrAdmin(req, res, req.params.name)) return;   // 🔐 본인 거래내역만
    const name = req.params.name;
    try {
        // 🚀 환불 요청 상태 + 상품·상점 정보 JOIN
        const txQuery = `SELECT t.*,
            (SELECT status FROM refund_requests WHERE txId = t.id ORDER BY id DESC LIMIT 1) as refund_status,
            (SELECT id FROM refund_requests WHERE txId = t.id ORDER BY id DESC LIMIT 1) as refund_request_id,
            p.is_package as p_is_package, p.package_data as p_package_data, p.storeId as p_storeId,
            (SELECT escrow_held FROM product_orders WHERE txId = t.id LIMIT 1) as escrowHeld,
            (SELECT settled FROM product_orders WHERE txId = t.id LIMIT 1) as orderSettled,
            (SELECT status FROM product_orders WHERE txId = t.id LIMIT 1) as orderStatus,
            s.name as storeName, s.category as storeCategory,
            (SELECT realname FROM users WHERE name = t.seller) as sellerRealname,
            (SELECT realname FROM users WHERE name = t.buyer) as buyerRealname
            FROM transactions t
            LEFT JOIN products p ON t.productId = p.id
            LEFT JOIN stores s ON p.storeId = s.id
            WHERE t.buyer=? OR t.seller=?`;
        const txs = await new Promise(r => db.all(txQuery, [name, name], (e, rows) => r(rows||[])));
        const tfs = await new Promise(r => db.all(`SELECT * FROM transfers WHERE sender=? OR receiver=?`, [name, name], (e, rows) => r(rows||[])));
        const dps = await new Promise(r => db.all(`SELECT * FROM deposits WHERE user_name=?`, [name], (e, rows) => r(rows||[])));
        const wds = await new Promise(r => db.all(`SELECT * FROM withdrawals WHERE name=?`, [name], (e, rows) => r(rows||[])));
        const pos = await new Promise(r => db.all(`SELECT * FROM payouts WHERE seller=? ORDER BY id DESC`, [name], (e, rows) => r(rows||[])));

        let history = [];
        txs.forEach(t => {
            const isBuyer = t.buyer === name;
            const escrowHeld = t.escrowHeld || 0;   // 💰 Admin 에스크로(통합관리) 판매 여부
            // (에스크로 판매도 판매자 거래내역에 '판매' 행으로 표시 → 각 행에 매출/정산 상태 표기)
            const refStatus = t.refund_status;
            const refundable = isBuyer && !t.refunded && refStatus !== 'pending'
                && escrowHeld === 0   // 에스크로 구매는 주문(구매내역/채팅카드)에서 환불 요청 — 거래내역 환불 버튼 비활성
                && t.productId && t.purchaseType !== 'refund' && t.purchaseType !== 'signup_bonus'
                && !['보안 수표 발행', '보안 수표 환원 충전', '신규 가입 정산 한도 축하금'].includes(t.productName);
            let baseType;
            if(t.purchaseType === 'refund') baseType = isBuyer ? '환불 수령' : '환불 지급';
            else if(t.purchaseType === 'signup_bonus') baseType = '가입 축하금';
            else if(t.productName === '보안 수표 발행') baseType = '보안 수표 발행';
            else if(t.productName === '보안 수표 환원 충전') baseType = '보안 수표 환원';
            else baseType = isBuyer ? '자산 구매' : '자산 판매';

            // 🚀 [v7] 패키지 상품이면 파일명 목록 추출
            let fileNames = [];
            try {
                if(t.p_is_package && t.p_package_data) {
                    const pkg = JSON.parse(t.p_package_data);
                    fileNames = (pkg.files || []).map(f => f.filename).filter(x => x).slice(0, 5);
                }
            } catch(e){}

            history.push({
                txId: t.id, type: baseType,
                date: t.date, rawDate: t.rawDate || t.date, productId: t.productId, purchaseType: t.purchaseType,
                amount: t.amount, productName: t.productName, buyer: t.buyer, seller: isBuyer ? t.seller : t.buyer,
                refunded: !!t.refunded, refundable, refundStatus: refStatus, refundRequestId: t.refund_request_id,
                storeName: t.storeName || null, storeId: t.p_storeId || null, fileNames: fileNames,
                makeKind: t.make_kind || null, storeCategory: t.storeCategory || null,   // 🦷 기공: 신규제작/리메이크/리페어
                isSeller: !isBuyer, escrowHeld: escrowHeld, settled: !!t.orderSettled, orderStatus: t.orderStatus || null,   // 💰 매출/정산 표기용
                refunded2: !!t.refunded,
                // 🧾 거래처 표기명(세금계산서와 통일): 상대방 실명(상호) → 없으면 브랜드 → ID
                counterpartyRealname: (isBuyer ? t.sellerRealname : t.buyerRealname) || null
            });
        });
        tfs.forEach(t => {
            let settle = null; try { if (t.memo) { const mo = JSON.parse(t.memo); if (mo && mo.kind === 'settlement') settle = mo; } } catch (_) {}
            if (settle && t.receiver === name) {
                // 💰 정산 입금 — 어떤 항목의 정산인지 상세(items)와 함께 하나의 기록으로 표시
                history.push({ type: '정산 입금', date: t.date, rawDate: t.rawDate || t.date, amount: t.amount,
                    seller: t.sender, sender: t.sender, receiver: t.receiver,
                    settle: { month: settle.month || '', salesTotal: settle.salesTotal || 0, payFee: settle.payFee || 0, payout: settle.payout || t.amount, items: settle.items || [] } });
            } else {
                history.push({ type: t.sender === name ? '송금 (출금)' : '송금 (입금)', date: t.date, rawDate: t.rawDate || t.date, amount: t.amount, seller: t.receiver || t.sender, sender: t.sender, receiver: t.receiver });
            }
        });
        dps.forEach(d => history.push({ type: `입금 신청 (${d.status})`, date: d.date, rawDate: d.rawDate || d.date, amount: d.amount, seller: 'Alpha K(Root)' }));
        wds.forEach(w => history.push({ type: `출금 집행 완료`, date: w.date, rawDate: w.rawDate || w.date, amount: w.amount, seller: '지정 등록 계좌' }));
        // 💸 정산 지급(등록계좌 직접 입금) — 어떤 항목의 정산인지 상세(items)와 함께 하나의 기록으로 표시
        pos.forEach(p => { let items = []; try { items = JSON.parse(p.items || '[]'); } catch (_) {}
            history.push({ type: '정산 지급', date: p.date, rawDate: p.rawDate || p.date, amount: p.amount,
                seller: 'Alpha K(Root)', sender: 'Alpha K(Root)', receiver: name,
                settle: { month: p.month || '', salesTotal: p.salesTotal || 0, payFee: p.payFee || 0, payout: p.amount || 0, items, bank: p.bank || '', account: p.account || '', auto: !!p.auto } }); });

        // 🚀 최신순 정렬 (rawDate 우선)
        history.sort((a,b) => {
            const da = new Date(a.rawDate || a.date).getTime() || 0;
            const dbb = new Date(b.rawDate || b.date).getTime() || 0;
            return dbb - da;
        });
        res.json(history);
    } catch(e) { res.json([]); }
});

// 🚀 환불 요청 (판매자 승인 대기 상태로 생성; 자금 이동 X)
app.post('/api/refund/request', (req, res) => {
    const me = requireUser(req, res); if (!me) return;   // ★신원=토큰(본문 requester 무시)
    const { txId, reason } = req.body;
    db.get(`SELECT * FROM transactions WHERE id = ?`, [txId], (err, tx) => {
        if(!tx) return res.status(404).json({ error: "거래 내역을 찾을 수 없습니다." });
        if(tx.buyer !== me) return res.status(403).json({ error: "구매자만 환불 요청할 수 있습니다." });
        if(tx.refunded) return res.status(400).json({ error: "이미 환불 처리된 거래입니다." });
        if(!tx.productId || tx.purchaseType === 'refund' || ['보안 수표 발행', '보안 수표 환원 충전'].includes(tx.productName)) {
            return res.status(400).json({ error: "해당 거래 유형은 환불할 수 없습니다." });
        }
        // 🔒 에스크로/구매확정/정산 주문은 이 경로 금지 — 주문 상세(/api/order/status)로만 환불.
        db.get(`SELECT id, status, escrow_held, settled, own_mid FROM product_orders WHERE txId = ?`, [txId], (eo, ord) => {
            if (ord && (Number(ord.escrow_held) > 0 || ord.own_mid || ord.settled || ['confirmed', 'settled'].includes(ord.status))) {
                return res.status(400).json({ error: "에스크로/구매확정 주문은 주문 상세에서 환불 요청해 주세요." });
            }
            db.get(`SELECT * FROM refund_requests WHERE txId = ? AND status = 'pending'`, [txId], (e2, existing) => {
                if(existing) return res.status(400).json({ error: "이미 환불 요청이 진행 중입니다. (판매자 승인 대기)" });
                const date = new Date().toLocaleString('ko-KR');
                db.run(`INSERT INTO refund_requests (txId, buyer, seller, productId, productName, amount, status, reason, request_date) VALUES (?, ?, ?, ?, ?, ?, 'pending', ?, ?)`,
                    [txId, tx.buyer, tx.seller, tx.productId, tx.productName, tx.amount, reason || '', date],
                    function(err3) {
                        if(err3) return res.status(500).json({ error: err3.message });
                        res.json({ success: true, requestId: this.lastID });
                    });
            });
        });
    });
});

// 🚀 판매자에게 들어온 환불 요청 (승인/거절 대기)
app.get('/api/refunds/incoming/:name', (req, res) => {
    if (!requireSelfOrAdmin(req, res, req.params.name)) return;   // 🔐 본인에게 온 환불요청만
    db.all(`SELECT * FROM refund_requests WHERE seller = ? AND status = 'pending' ORDER BY id DESC`, [req.params.name], (err, rows) => res.json(rows || []));
});
// 🚀 구매자가 보낸 모든 환불 요청 이력
app.get('/api/refunds/outgoing/:name', (req, res) => {
    if (!requireSelfOrAdmin(req, res, req.params.name)) return;   // 🔐 본인이 보낸 환불요청만
    db.all(`SELECT * FROM refund_requests WHERE buyer = ? ORDER BY id DESC`, [req.params.name], (err, rows) => res.json(rows || []));
});

// 🚀 판매자가 환불 승인/거절
app.post('/api/refund/decide', (req, res) => {
    const me = requireUser(req, res); if (!me) return;   // ★신원=토큰(본문 decider 무시)
    const { requestId, decision } = req.body; // decision: 'approve' | 'reject'
    db.get(`SELECT * FROM refund_requests WHERE id = ?`, [requestId], (err, rq) => {
        if(!rq) return res.status(404).json({ error: '환불 요청을 찾을 수 없습니다.' });
        if(rq.seller !== me) return res.status(403).json({ error: '판매자만 결정할 수 있습니다.' });   // DB의 seller와 토큰 신원 대조
        if(rq.status !== 'pending') return res.status(400).json({ error: '이미 처리된 요청입니다.' });
        const date = new Date().toLocaleString('ko-KR');
        if(decision === 'reject') {
            db.run(`UPDATE refund_requests SET status = 'rejected', decision_date = ? WHERE id = ? AND status = 'pending'`, [date, requestId], () => res.json({ success: true, status: 'rejected' }));
        } else if(decision === 'approve') {
            // 🔒 에스크로/구매확정/정산 주문은 이 경로 금지(→ /api/order/status).
            db.get(`SELECT escrow_held, settled, status, own_mid FROM product_orders WHERE txId = ?`, [rq.txId], (eo, ord) => {
                if (ord && (Number(ord.escrow_held) > 0 || ord.own_mid || ord.settled || ['confirmed', 'settled'].includes(ord.status))) {
                    return res.status(400).json({ error: '에스크로/구매확정 주문은 주문 상세에서 처리해 주세요.' });
                }
                if (_refundBusy.has('tx' + rq.txId)) return res.status(409).json({ error: '환불을 처리하고 있습니다. 잠시만 기다려 주세요.' });
                _refundBusy.add('tx' + rq.txId); res.on('close', () => _refundBusy.delete('tx' + rq.txId));
                const rawDate = new Date().toISOString();
                _refundTxCard(rq).then(pc => { if (!pc.ok) return res.status(502).json({ error: pc.error });
                _tx(() => {
                    db.run('BEGIN IMMEDIATE');
                    // 요청 상태 원자적 확정(이중 환불 차단)
                    db.run(`UPDATE refund_requests SET status = 'approved', decision_date = ? WHERE id = ? AND status = 'pending'`, [date, requestId], function(fe) {
                        if (fe) { db.run('ROLLBACK'); return res.status(500).json({ error: fe.message }); }
                        if (this.changes === 0) { db.run('ROLLBACK'); return res.status(400).json({ error: '이미 처리된 요청입니다.' }); }
                        // 판매자 → 구매자 환불(원자적 조건부 차감)
                        db.run(`UPDATE users SET balance = balance - ? WHERE name = ? AND (balance >= ? OR ? = 1)`, [pc.own ? 0 : rq.amount, rq.seller, rq.amount, pc.own ? 1 : 0], function(ue) {
                            if (ue) { db.run('ROLLBACK'); return res.status(500).json({ error: ue.message }); }
                            if (this.changes === 0) { db.run('ROLLBACK'); return res.status(400).json({ error: '잔액 부족으로 환불 승인 불가' }); }
                            if (!pc.card) db.run(`UPDATE users SET balance = balance + ? WHERE name = ?`, [rq.amount, rq.buyer]);   // 카드는 카드사로 돌아간다
                            db.run(`UPDATE transactions SET refunded = 1 WHERE id = ?`, [rq.txId]);
                            db.run(`INSERT INTO transactions (buyer, seller, productId, productName, amount, purchaseType, rawDate, date, refunded) VALUES (?, ?, ?, ?, ?, 'refund', ?, ?, 1)`,
                                [rq.seller, rq.buyer, rq.productId, `[환불] ${rq.productName}`, rq.amount, rawDate, date]);
                            db.run('COMMIT', () => res.json({ success: true, status: 'approved', amount: rq.amount, card: !!pc.card }));
                        });
                    });
                });
                }).catch(e => { console.error('환불 오류:', e.message); if (!res.headersSent) res.status(500).json({ error: '환불을 처리하지 못했습니다. 관리자에게 문의해 주세요.' }); });
            });
        } else {
            res.status(400).json({ error: '결정 유형이 올바르지 않습니다.' });
        }
    });
});

// 🚀 레거시 호환: /api/refund 요청을 새 요청 흐름으로 라우팅 (즉시 처리가 아닌 승인 대기 생성)
app.post('/api/refund', (req, res) => {
    // Express 5에서 app._router.handle 제거됨 → 307 리다이렉트로 새 흐름 라우팅(본문/메서드 보존)
    res.redirect(307, '/api/refund/request');
});

// ============================================================================================
// 🧾 전자세금계산서 + 정산(배민식: Admin 단독 일괄) — 전자세금계산서 ASP 어댑터(기본 Mock, env로 live 전환)
//  📌 사용 예정 ASP = 팍스빌(Paxbill, 2026-10-22 확정 — 어댑터 명칭과 일치). ⚠ 팍스빌 실 API 문서/테스트키 수령 후,
//     그 규격(인증·요청/응답 포맷)에 맞춰 아래 _postToPaxbill 요청 바디/헤더/엔드포인트를 확정해야 함. 현재는 범용 REST(Bearer+X-Paxbill-Secret) 어댑터·MOCK.
//  국세청 전송 API가 없으면 Mock으로 발행 기록만 남기고 프런트에서 PDF 출력. 계약 후 env 넣으면 live.
// ============================================================================================
function _digits(v){ return String(v == null ? '' : v).replace(/\D/g, ''); }
function _n(v){ return Math.max(0, Math.round(Number(v) || 0)); }
function _taxNow(){ return new Date().toISOString(); }
function _isLivePaxbill(){ return String(process.env.PAXBILL_MODE||'').toLowerCase()==='live' && !!process.env.PAXBILL_API_BASE && !!process.env.PAXBILL_API_KEY; }
function _paxbillStatus(){ return { mode: _isLivePaxbill()?'live':'mock', baseSet: !!process.env.PAXBILL_API_BASE, issuePath: process.env.PAXBILL_ISSUE_PATH||'/tax-invoices/issue-and-send', statusPath: process.env.PAXBILL_STATUS_PATH||'/tax-invoices/status' }; }
async function _postToPaxbill(pathKey, payload){
    const st = _paxbillStatus();
    if (st.mode !== 'live') {
        const id = 'MOCK-' + Date.now().toString(36).toUpperCase() + '-' + crypto.randomBytes(3).toString('hex').toUpperCase();
        return { ok:true, mock:true, invoiceNo:id, issueStatus:'issued', ntsStatus:'nts_sent_mock', message:'테스트 모드: 실제 팍스빌/국세청 전송은 수행하지 않았습니다.' };
    }
    if (typeof fetch !== 'function') throw new Error('Node 18+ 또는 node-fetch 필요(fetch 없음)');
    const path = pathKey === 'status' ? st.statusPath : st.issuePath;
    const base = String(process.env.PAXBILL_API_BASE).replace(/\/$/, '');
    const url = base + (path.startsWith('/') ? path : '/' + path);
    const r = await fetch(url, { method:'POST', headers:{ 'Content-Type':'application/json', 'Accept':'application/json', 'Authorization':`Bearer ${process.env.PAXBILL_API_KEY}`, 'X-Paxbill-Secret':process.env.PAXBILL_SECRET||'' }, body: JSON.stringify(payload) });
    const txt = await r.text(); let data; try { data = JSON.parse(txt); } catch(_) { data = { raw: txt }; }
    if (!r.ok) throw new Error('팍스빌 API 오류: ' + ((data && (data.message||data.error||data.raw)) || ('HTTP ' + r.status)));
    return Object.assign({ ok:true, mock:false }, data || {});
}
// 정산 변수 조회 — 수수료율 2.7% + VAT 10%(수수료의 10%=0.27%), 총 부담 2.97%.
function _taxConfig(cb){
    db.all(`SELECT key,value FROM settings WHERE key IN ('tax_fee_rate','tax_vat_rate','tax_card_fee_rate','tax_txn_fee_rate')`, [], (e, rows) => {
        const m = {}; (rows||[]).forEach(r => m[r.key] = r.value);
        let feeRate = parseFloat(m.tax_fee_rate);
        if (isNaN(feeRate)) { const c = parseFloat(m.tax_card_fee_rate), t = parseFloat(m.tax_txn_fee_rate); feeRate = (isNaN(c)?0:c) + (isNaN(t)?0:t); if (!feeRate) feeRate = 2.7; }   // 하위호환
        let vatRate = parseFloat(m.tax_vat_rate); if (isNaN(vatRate)) vatRate = 10;
        cb({ feeRate, vatRate, payFeeRate: feeRate * (1 + vatRate/100),
             cardFeeRate: feeRate, txnFeeRate: 0 });   // 하위호환 필드
    });
}
// 매출 → 정산 내역. 수수료(공급가)=매출×2.7%(원단위 버림), VAT=수수료×10%(원단위 버림), 총수수료=수수료+VAT(≈2.97%), 지급액=매출−총수수료.
//  예) 매출 10,000 → 수수료 270, VAT 27, 총 297, 지급 9,703.
function _settleCalc(salesTotal, cfg){
    salesTotal = _n(salesTotal);
    let feeRate = parseFloat(cfg && cfg.feeRate); if (isNaN(feeRate)) feeRate = 2.7;
    let vatRate = parseFloat(cfg && cfg.vatRate); if (isNaN(vatRate)) vatRate = 10;
    const fee = Math.floor(salesTotal * feeRate / 100);   // 수수료(공급가) — 원단위 이하 버림
    const vat = Math.floor(fee * vatRate / 100);          // VAT — 원단위 이하 버림
    const payFee = fee + vat;                             // 총 수수료(=Admin 수입, ≈2.97%)
    const payout = salesTotal - payFee;                   // 상점 지급액
    return { salesTotal, fee, vat, payFee, feeRate, vatRate, payout,
        // 하위호환(세금계산서: 공급가액=fee, 세액=vat)
        cardFee: fee, txnFee: vat, commissionTotal: fee, feeSubtotal: fee, vatOnFees: vat, swFee: 0 };
}
const _salesWhere = `t.productId IS NOT NULL AND IFNULL(t.refunded,0)=0 AND t.purchaseType IS NOT NULL AND t.purchaseType NOT IN ('refund','signup_bonus')`;

// 팍스빌 연동 모드(live/mock)
app.get('/api/tax/config/status', (req, res) => { res.json(_paxbillStatus()); });
// 정산 변수 조회/변경(Admin)
app.get('/api/tax/config', (req, res) => { _taxConfig(cfg => res.json(cfg)); });
app.post('/api/tax/config', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const map = { tax_fee_rate: req.body.feeRate, tax_vat_rate: req.body.vatRate };
    const entries = Object.entries(map).filter(([k, v]) => v != null && v !== '');
    if (!entries.length) return _taxConfig(cfg => res.json({ success: true, config: cfg }));
    let n = 0; entries.forEach(([k, v]) => db.run(`INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value`, [k, String(v)], () => { if (++n === entries.length) _taxConfig(cfg => res.json({ success: true, config: cfg })); }));
});
// 🏬 [상점 관리] Admin: 등록된 상점 목록/검색 + Admin 통합관리(admin_managed) 여부. 체크 시 해당 상점은 에스크로/정산 대상.
app.get('/api/admin/stores', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const q = String(req.query.q || '').trim();
    let where = `1=1`; const params = [];
    if (q) { where += ` AND (s.name LIKE ? OR s.owner LIKE ? OR IFNULL(s.bizNo,'') LIKE ?)`; const like = '%' + q + '%'; params.push(like, like, like); }
    db.all(`SELECT s.id, s.name, s.owner, s.status, s.bizType, s.bizNo, IFNULL(s.admin_managed,0) admin_managed,
                   (SELECT realname FROM users WHERE name = s.owner) ownerRealname,
                   (SELECT COUNT(*) FROM products p WHERE p.storeId = s.id) productCount
            FROM stores s WHERE ${where} ORDER BY s.admin_managed DESC, s.name ASC LIMIT 500`, params,
        (err, rows) => err ? res.status(500).json({ error: err.message }) : res.json({ stores: rows || [] }));
});
app.post('/api/admin/store/manage', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const { storeId, managed } = req.body || {};
    if (!storeId) return res.status(400).json({ error: 'storeId 필요' });
    db.run(`UPDATE stores SET admin_managed = ? WHERE id = ?`, [managed ? 1 : 0, storeId],
        function(err) { if (err) return res.status(500).json({ error: err.message }); res.json({ success: true, storeId, managed: managed ? 1 : 0, changed: this.changes }); });
});
// 👑 [관리자] 전체 상품 주문(판매 상태) 조회 — 상태/검색 필터. 모든 상점의 주문을 상태와 함께.
app.get('/api/admin/orders', (req, res) => {
    const sc = reqAdminOrOwner(req, res); if (!sc) return;
    const status = String(req.query.status || '').trim();
    const q = String(req.query.q || '').trim();
    let where = `1=1`; const params = [];
    if (!sc.isAdmin) { where += ` AND o.seller = ?`; params.push(sc.me); }   // 상점주=본인 판매분만
    if (status) { where += ` AND o.status = ?`; params.push(status); }
    if (q) { where += ` AND (o.buyer LIKE ? OR o.seller LIKE ? OR IFNULL(pr.name,'') LIKE ? OR IFNULL(s.name,'') LIKE ?)`; const like = '%' + q + '%'; params.push(like, like, like, like); }
    db.all(`SELECT o.id, o.productId, o.buyer, o.seller, o.status, o.amount, o.tracking, o.courier,
                   o.created_at, o.delivered_at, o.confirmed_at, o.escrow_held, o.settled, o.settled_at, o.settle_month, o.txId,
                   pr.name AS productName, s.name AS storeName, IFNULL(s.admin_managed,0) AS storeManaged,
                   (SELECT realname FROM users WHERE name = o.buyer) AS buyerRealname
            FROM product_orders o
            LEFT JOIN products pr ON pr.id = o.productId
            LEFT JOIN stores s ON pr.storeId = s.id
            WHERE ${where} ORDER BY o.id DESC LIMIT 1000`, params,
        (err, rows) => err ? res.status(500).json({ error: err.message }) : res.json({ orders: rows || [] }));
});
// 👑 [관리자] 전체 거래내역 조회 — 모든 사용자/상점의 거래.
app.get('/api/admin/transactions', (req, res) => {
    const sc = reqAdminOrOwner(req, res); if (!sc) return;
    const q = String(req.query.q || '').trim();
    const month = String(req.query.month || '').slice(0, 7);
    let where = `1=1`; const params = [];
    if (!sc.isAdmin) { where += ` AND t.seller = ?`; params.push(sc.me); }   // 상점주=본인 판매분만
    if (q) { where += ` AND (t.buyer LIKE ? OR t.seller LIKE ? OR IFNULL(t.productName,'') LIKE ?)`; const like = '%' + q + '%'; params.push(like, like, like); }
    if (month) { where += ` AND substr(IFNULL(t.rawDate,t.date),1,7) = ?`; params.push(month); }
    db.all(`SELECT t.id, t.buyer, t.seller, t.productId, t.productName, t.amount, t.purchaseType, t.date, t.rawDate, IFNULL(t.refunded,0) refunded
            FROM transactions t WHERE ${where} ORDER BY t.id DESC LIMIT 2000`, params,
        (err, rows) => err ? res.status(500).json({ error: err.message }) : res.json({ transactions: rows || [] }));
});
// 👑 [관리자/상점주] 통합 매출 원장 — '전체 주문(판매 상태)'과 '전체 거래내역'을 하나로 합쳐,
//   주문 1건 = 원장 1행(고유 주문#, 연결 거래#, 정산금액·이익금·잔여금 포함). 주문에 연결되지 않은 즉시결제/환불 거래도 별도 행으로 표시.
//   검색: q(구매자·판매자·상품·상점), status(주문 상태), month(YYYY-MM), store(상점 id/명).
app.get('/api/admin/ledger', (req, res) => {
    const sc = reqAdminOrOwner(req, res); if (!sc) return;
    const status = String(req.query.status || '').trim();
    const q = String(req.query.q || '').trim();
    const month = String(req.query.month || '').slice(0, 7);
    const store = String(req.query.store || '').trim();
    const category = String(req.query.category || '').trim();   // 카테고리(판매자 업체유형: dental_lab/dental_clinic 등)
    const like = '%' + q + '%';
    const _revStatus = { refunded: 1, rejected: 1, cancelled: 1 };
    // 📅 created_at이 한국어 로케일 문자열("2026. 9. 9. AM 4:31:56")로 저장된 경우가 있어 substr 월비교가 실패한다.
    //   → ISO/한국어 로케일 모두 파싱해 정렬키(ts)·귀속월(ym)을 JS에서 안전 계산.
    const _parseDate = (s) => {
        if (!s) return null;
        s = String(s).trim();
        let m = s.match(/(\d{4})[.\-/\s]+(\d{1,2})[.\-/\s]+(\d{1,2})(?:[.\sT]+(?:(AM|PM|오전|오후)\s*)?(\d{1,2}):(\d{2})(?::(\d{2}))?)?/);
        if (!m) { const d = new Date(s); return isNaN(d) ? null : { ts: d.getTime(), ym: s.slice(0, 7) }; }
        let [, y, mo, da, ap, hh, mi, ss] = m;
        y = +y; mo = +mo; da = +da; hh = hh ? +hh : 0; mi = mi ? +mi : 0; ss = ss ? +ss : 0;
        if ((ap === 'PM' || ap === '오후') && hh < 12) hh += 12;
        if ((ap === 'AM' || ap === '오전') && hh === 12) hh = 0;
        const d = new Date(y, mo - 1, da, hh, mi, ss);
        return { ts: d.getTime(), ym: y + '-' + String(mo).padStart(2, '0') };
    };
    _taxConfig((cfg) => {
        // ── 1) 주문 원장(+ 연결 거래) ── (월 필터는 JS에서 안전 처리 — SQL substr 미사용)
        let ow = `1=1`; const op = [];
        if (!sc.isAdmin) { ow += ` AND o.seller = ?`; op.push(sc.me); }
        if (status) { ow += ` AND o.status = ?`; op.push(status); }
        if (q) { ow += ` AND (o.buyer LIKE ? OR o.seller LIKE ? OR IFNULL(pr.name,'') LIKE ? OR IFNULL(s.name,'') LIKE ?)`; op.push(like, like, like, like); }
        if (store) { ow += ` AND (s.id = ? OR IFNULL(s.name,'') LIKE ?)`; op.push(store, '%' + store + '%'); }
        if (category) { ow += ` AND IFNULL(su.business_type,'individual') = ?`; op.push(category); }
        db.all(`SELECT o.id, o.productId, o.buyer, o.seller, o.status, o.amount, o.tracking, o.courier, o.pay_method, o.pg_approval,
                       o.created_at, o.delivered_at, o.confirmed_at, o.escrow_held, o.settled, o.settled_at, o.settle_month, o.txId,
                       pr.name AS productName, s.id AS storeId, s.name AS storeName, IFNULL(s.admin_managed,0) AS storeManaged,
                       IFNULL(su.business_type,'individual') AS sellerType,
                       (SELECT realname FROM users WHERE name = o.buyer) AS buyerRealname,
                       t.rawDate AS txDate, t.pay_method AS txPayMethod, t.pg_approval AS txPgApproval, IFNULL(t.refunded,0) AS txRefunded
                FROM product_orders o
                LEFT JOIN products pr ON pr.id = o.productId
                LEFT JOIN stores s ON pr.storeId = s.id
                LEFT JOIN users su ON su.name = o.seller
                LEFT JOIN transactions t ON t.id = o.txId
                WHERE ${ow} ORDER BY o.id DESC LIMIT 2000`, op, (e1, orders) => {
            if (e1) return res.status(500).json({ error: e1.message });
            orders = orders || [];
            // ── 2) 주문에 연결되지 않은 거래(즉시결제·환불·기타) ──
            let tw = `t.id NOT IN (SELECT txId FROM product_orders WHERE txId IS NOT NULL)`; const tp = [];
            if (!sc.isAdmin) { tw += ` AND t.seller = ?`; tp.push(sc.me); }
            if (q) { tw += ` AND (t.buyer LIKE ? OR t.seller LIKE ? OR IFNULL(t.productName,'') LIKE ?)`; tp.push(like, like, like); }
            if (category) { tw += ` AND IFNULL((SELECT business_type FROM users WHERE name=t.seller),'individual') = ?`; tp.push(category); }
            // status 필터가 걸리면(주문 상태 개념) 순수 거래행은 제외
            const skipTxns = !!status;
            const runTxns = (cb) => {
                if (skipTxns) return cb([]);
                db.all(`SELECT t.id, t.buyer, t.seller, t.productId, t.productName, t.amount, t.purchaseType, t.date, t.rawDate, t.pay_method, t.pg_approval, IFNULL(t.refunded,0) refunded,
                               IFNULL((SELECT business_type FROM users WHERE name=t.seller),'individual') sellerType
                        FROM transactions t WHERE ${tw} ORDER BY t.id DESC LIMIT 2000`, tp, (e2, txns) => cb(e2 ? [] : (txns || [])));
            };
            runTxns((txns) => {
                let entries = [];
                // 주문 행
                orders.forEach(o => {
                    const amt = Number(o.amount) || 0;
                    const valid = !_revStatus[o.status] && amt > 0;
                    const calc = valid ? _settleCalc(amt, cfg) : { payout: 0, payFee: 0 };
                    const remain = (o.escrow_held > 0 && !o.settled && ['delivered', 'confirmed'].includes(o.status)) ? Number(o.escrow_held) : 0;
                    // 정산해 주어야 할 금액 = 잔여금(보관중)에서 판매자에게 지급할 몫(수수료 제외)
                    const payable = remain > 0 ? _settleCalc(remain, cfg).payout : 0;
                    // 💰 정산예정일 = min(구매확정+3영업일, 배송완료+5영업일). 정산지급 가능 = 구매확정·에스크로·미정산·통합관리 상점.
                    const settleDueAt = _settleDueISO(o.confirmed_at, o.delivered_at) || '';
                    const settleEligible = !!(o.status === 'confirmed' && o.escrow_held > 0 && !o.settled && o.storeManaged);
                    const rawDate = o.txDate || o.confirmed_at || o.delivered_at || o.created_at || '';
                    const pd = _parseDate(rawDate);
                    entries.push({
                        kind: 'order', orderId: o.id, txId: o.txId || null,
                        date: rawDate, ts: pd ? pd.ts : 0, ym: pd ? pd.ym : '',
                        buyer: o.buyer, buyerRealname: o.buyerRealname || '', seller: o.seller,
                        storeId: o.storeId || '', storeName: o.storeName || '', storeManaged: !!o.storeManaged,
                        productName: o.productName || o.productId || '', amount: amt,
                        status: o.status, tracking: o.tracking || '', courier: o.courier || '',
                        payout: valid ? calc.payout : 0, profit: valid ? calc.payFee : 0, remain, payable,
                        settled: !!o.settled, settledAt: o.settled_at || '', settleMonth: o.settle_month || '',
                        settleDueAt, settleEligible, confirmedAt: o.confirmed_at || '', deliveredAt: o.delivered_at || '',
                        payMethod: (o.txPayMethod || o.pay_method || ''), pgApproval: (o.txPgApproval || o.pg_approval || ''), sellerType: o.sellerType || '',
                        refunded: !!o.txRefunded, valid
                    });
                });
                // 순수 거래 행
                txns.forEach(t => {
                    const amt = Number(t.amount) || 0;
                    const isSale = amt > 0 && t.productId && !t.refunded && t.purchaseType && !['refund', 'signup_bonus'].includes(t.purchaseType);
                    const calc = isSale ? _settleCalc(amt, cfg) : { payout: 0, payFee: 0 };
                    const rawDate = t.rawDate || t.date || '';
                    const pd = _parseDate(rawDate);
                    entries.push({
                        kind: 'txn', orderId: null, txId: t.id,
                        date: rawDate, ts: pd ? pd.ts : 0, ym: pd ? pd.ym : '',
                        buyer: t.buyer, buyerRealname: '', seller: t.seller,
                        storeId: '', storeName: '', storeManaged: false,
                        productName: t.productName || t.productId || '', amount: amt,
                        status: t.refunded ? 'refunded' : (t.purchaseType || 'txn'),
                        tracking: '', courier: '',
                        payout: isSale ? calc.payout : 0, profit: isSale ? calc.payFee : 0, remain: 0,
                        settled: false, settledAt: '', settleMonth: '',
                        payMethod: (t.pay_method || ''), pgApproval: (t.pg_approval || ''), sellerType: t.sellerType || '',
                        refunded: !!t.refunded, valid: isSale, purchaseType: t.purchaseType || ''
                    });
                });
                // 📅 월 필터(JS) — 로케일 문자열도 안전 반영
                if (month) entries = entries.filter(e => e.ym === month);
                // 최신순(파싱 타임스탬프 우선, 없으면 id)
                entries.sort((a, b) => (b.ts - a.ts) || ((b.orderId || b.txId || 0) - (a.orderId || a.txId || 0)));
                // 합계(필터 반영 후)
                let totAmt = 0, totPayout = 0, totProfit = 0, totRemain = 0, totPayable = 0, totSettledPayout = 0, saleCount = 0;
                entries.forEach(e => {
                    if (e.valid) { totAmt += e.amount; totPayout += e.payout; totProfit += e.profit; saleCount++; if (e.settled) totSettledPayout += e.payout; }
                    totRemain += (e.remain || 0); totPayable += (e.payable || 0);
                });
                res.json({
                    entries,
                    totals: { count: entries.length, saleCount, amount: totAmt, payout: totPayout, profit: totProfit, remain: totRemain, payable: totPayable, settledPayout: totSettledPayout },
                    feeRate: cfg.feeRate, vatRate: cfg.vatRate
                });
            });
        });
    });
});
// 👑 [관리자] 회원 원장 — 전 회원 + 영업 집계(판매/구매/미정산). 회원 원장→매출→정산→세금계산서 관리 흐름의 시작점.
app.get('/api/admin/members', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const q = String(req.query.q || '').trim();
    const btype = String(req.query.business_type || '').trim();
    const approval = String(req.query.approval || '').trim();
    let where = `1=1`; const params = [];
    // 🔎 ID·실명·상호·전화·이메일 + '거래처(partner_clinics) 정보'까지 검색(거래처 이름/전화/주소로도 회원을 찾음)
    if (q) { where += ` AND (u.name LIKE ? OR IFNULL(u.realname,'') LIKE ? OR IFNULL(u.biz_company,'') LIKE ? OR IFNULL(u.phone,'') LIKE ? OR IFNULL(u.email,'') LIKE ? OR IFNULL(u.partner_clinics,'') LIKE ?)`; const like = '%' + q + '%'; params.push(like, like, like, like, like, like); }
    if (btype) { where += ` AND IFNULL(u.business_type,'individual') = ?`; params.push(btype); }
    if (approval) { where += ` AND IFNULL(u.approval_status,'approved') = ?`; params.push(approval); }
    db.all(`SELECT u.name, u.realname, IFNULL(u.business_type,'individual') business_type, u.phone, u.email,
                   u.biz_no, u.biz_company, u.biz_ceo, IFNULL(u.approval_status,'approved') approval_status,
                   IFNULL(u.balance,0) balance, u.terms_agreed_at, u.privacy_agreed_at,
                   (SELECT COUNT(*) FROM stores s WHERE s.owner=u.name) storeCount,
                   (SELECT GROUP_CONCAT(s.name, ', ') FROM stores s WHERE s.owner=u.name) storeNames,
                   (SELECT COUNT(*) FROM product_orders o WHERE o.seller=u.name) sellOrders,
                   (SELECT IFNULL(SUM(o.amount),0) FROM product_orders o WHERE o.seller=u.name AND o.status='confirmed') sellSales,
                   (SELECT IFNULL(SUM(o.escrow_held),0) FROM product_orders o WHERE o.seller=u.name AND o.status='confirmed' AND o.escrow_held>0 AND o.settled=0) sellUnsettled,
                   (SELECT COUNT(*) FROM product_orders o WHERE o.buyer=u.name) buyOrders,
                   (SELECT IFNULL(SUM(o.amount),0) FROM product_orders o WHERE o.buyer=u.name AND o.status='confirmed') buySpent
            FROM users u WHERE ${where} ORDER BY u.name ASC LIMIT 2000`, params,
        (err, rows) => err ? res.status(500).json({ error: err.message }) : res.json({ members: rows || [], adminAccount: _adminAccount() }));
});
// 🏥 거래처(partner_clinic) 1건이 '가입한 회원'과 일치하는지 판정 → 일치하는 회원 name 반환(없으면 null).
//   판정: 연락처>이메일>이름(상점/실명)+주소. _autoFriendFromClinics와 동일 규칙.
function _clinicMatchedUser(c, users, storeNames, excludeName) {
    const cPhone = _digits(c && c.phone), cEmail = String((c && c.email) || '').trim().toLowerCase();
    const cName = _normTxt(c && c.name), cAddr = _normTxt(c && c.addr);
    for (const u of users) {
        if (!u.name || u.name === excludeName) continue;
        if (cPhone.length >= 9 && _digits(u.phone) === cPhone) return u.name;
        if (cEmail && String(u.email || '').trim().toLowerCase() === cEmail) return u.name;
        if (cName && cAddr) {
            const names = (storeNames[u.name] || []).concat([_normTxt(u.realname), _normTxt(u.name), _normTxt(u.biz_company)]).filter(Boolean);
            const uAddr = _normTxt(u.shipping_address) || _normTxt(u.biz_addr);
            const nameHit = names.some(n => n && (n === cName || (n.length >= 4 && cName.indexOf(n) >= 0) || (cName.length >= 4 && n.indexOf(cName) >= 0)));
            const addrHit = uAddr && cAddr && (uAddr.indexOf(cAddr.slice(0, 10)) >= 0 || cAddr.indexOf(uAddr.slice(0, 10)) >= 0);
            if (nameHit && addrHit) return u.name;
        }
    }
    return null;
}
// 🏥 새 회원 가입 시 — 다른 회원들이 '거래처'로 적어둔 정보 중 이 신규 회원과 일치하는 항목을 신규 회원의 실제 가입정보로 업데이트(+연결).
function _syncClinicsOnRegister(newName) {
    db.get(`SELECT name, realname, biz_company, phone, shipping_address, biz_addr, email FROM users WHERE name=?`, [newName], (e, nu) => {
        if (e || !nu) return;
        const canonName = (nu.biz_company || nu.realname || nu.name || '').trim();
        const canonAddr = (nu.biz_addr || nu.shipping_address || '').trim();
        db.all(`SELECT name, partner_clinics FROM users WHERE partner_clinics IS NOT NULL AND partner_clinics!='' AND name!=?`, [newName], (e2, rows) => {
            (rows || []).forEach(r => {
                let arr = []; try { arr = JSON.parse(r.partner_clinics) || []; } catch (_) { return; }
                let changed = false;
                arr = arr.map(c => {
                    const mu = _clinicMatchedUser(c, [nu], {}, r.name);
                    if (mu === nu.name) {
                        changed = true;
                        return Object.assign({}, c, { name: canonName || c.name, phone: (nu.phone || c.phone), addr: (canonAddr || c.addr), email: (nu.email || c.email || ''), memberId: nu.name });
                    }
                    return c;
                });
                if (changed) db.run(`UPDATE users SET partner_clinics=? WHERE name=?`, [JSON.stringify(arr), r.name], () => {});
            });
        });
    });
}
// 🤝 새 회원 가입 시 — 이 회원을 '거래처'로 등록해 둔 상점/회원(users.partner_clinics + stores.partner_clinics)과 자동으로 친구 연결.
//    (기존 회원 케이스는 거래처 저장 시 _autoFriendFromClinics 가 처리. 이 함수는 '미가입 거래처가 나중에 가입'하는 케이스를 담당.)
function _autoFriendOnRegister(newName) {
    db.get(`SELECT name, realname, biz_company, phone, shipping_address, biz_addr, email FROM users WHERE name=?`, [newName], (e, nu) => {
        if (e || !nu) return;
        const linkIfMatch = (clinicsJson, ownerName, src) => {
            if (!ownerName || ownerName === newName) return;
            let arr = []; try { arr = JSON.parse(clinicsJson || '[]') || []; } catch (_) { return; }
            for (const c of arr) {
                try { if (_clinicMatchedUser(c, [nu], {}, ownerName) === nu.name) { _linkFriends(ownerName, nu.name, () => {}); console.log('🤝 거래처 자동 친구(가입):', ownerName, '→', nu.name, '(' + src + ')'); break; } } catch (_) {}
            }
        };
        db.all(`SELECT name, partner_clinics FROM users WHERE partner_clinics IS NOT NULL AND partner_clinics!='' AND name!=?`, [newName], (e2, urows) => {
            (urows || []).forEach(r => linkIfMatch(r.partner_clinics, r.name, 'user'));
        });
        db.all(`SELECT owner, partner_clinics FROM stores WHERE partner_clinics IS NOT NULL AND partner_clinics!=''`, [], (e3, srows) => {
            (srows || []).forEach(r => linkIfMatch(r.partner_clinics, r.owner, 'store'));
        });
    });
}
// 🏥 거래처 1건에 대한 '가입 회원 후보군' — 입력한 정보가 하나라도 맞으면 후보. 점수 내림차순.
//   규칙 가중치: 사업자번호/전화/이메일=강함, 상호(상점/실명)=중간(+주소 동반 시 가점), 주소=보조.
function _clinicCandidatesFull(c, users, storeNamesN, storeNamesRaw, excludeName) {
    const cPhone = _digits(c && c.phone), cEmail = String((c && c.email) || '').trim().toLowerCase();
    const cName = _normTxt(c && c.name), cAddr = _normTxt(c && c.addr), cBiz = _digits(c && c.bizNo);
    const cands = [];
    for (const u of users) {
        if (!u.name || u.name === excludeName) continue;
        const fields = []; let score = 0;
        if (cPhone.length >= 9 && _digits(u.phone) === cPhone) { fields.push('전화'); score += 50; }
        if (cEmail && String(u.email || '').trim().toLowerCase() === cEmail) { fields.push('이메일'); score += 45; }
        if (cBiz.length >= 8 && _digits(u.biz_no) === cBiz) { fields.push('사업자번호'); score += 50; }
        const names = (storeNamesN[u.name] || []).concat([_normTxt(u.realname), _normTxt(u.name), _normTxt(u.biz_company)]).filter(Boolean);
        const nameHit = cName && names.some(n => n && (n === cName || (n.length >= 3 && cName.indexOf(n) >= 0) || (cName.length >= 3 && n.indexOf(cName) >= 0)));
        const uAddr = _normTxt(u.biz_addr) || _normTxt(u.shipping_address);
        const addrHit = cAddr && uAddr && (uAddr.indexOf(cAddr.slice(0, 8)) >= 0 || cAddr.indexOf(uAddr.slice(0, 8)) >= 0);
        if (nameHit) { fields.push('상호/상점명'); score += 25; if (addrHit) score += 15; }
        if (addrHit) { fields.push('주소'); score += 20; }
        if (score > 0) cands.push({
            name: u.name, bizName: (u.biz_company || u.realname || u.name), realname: u.realname || '', phone: u.phone || '',
            addr: (u.biz_addr || u.shipping_address || ''), bizNo: u.biz_no || '', ceo: u.biz_ceo || '', email: u.email || '',
            business_type: u.business_type || '', storeName: (storeNamesRaw[u.name] || ''), matchFields: fields, score
        });
    }
    cands.sort((a, b) => b.score - a.score);
    return cands.slice(0, 6);
}
// 🏥 [영업관리] 특정 회원의 거래처 목록 + 각 거래처의 '가입 회원 후보군'(사용자가 확인해 연결·갱신). 관리자 또는 본인만.
app.get('/api/admin/members/:name/clinics', (req, res) => {
    const sc = reqAdminOrOwner(req, res); if (!sc) return;
    const target = String(req.params.name || '').trim();
    if (!sc.isAdmin && sc.me !== target) return res.status(403).json({ error: '본인 거래처만 조회할 수 있습니다.' });
    db.get(`SELECT u.name, IFNULL(u.business_type,'individual') business_type, u.realname, u.phone, u.office_phone, u.postal_code, u.email, u.shipping_address,
                   u.biz_no, u.biz_company, u.biz_ceo, u.biz_addr, u.biz_industry, u.biz_item, u.tax_email,
                   u.bank, u.account, IFNULL(u.balance,0) balance, u.license_no, IFNULL(u.approval_status,'approved') approval_status,
                   u.mid, u.mid_issued_at,
                   u.terms_agreed_at, u.privacy_agreed_at, u.partner_clinics,
                   (SELECT GROUP_CONCAT(s.name, ', ') FROM stores s WHERE s.owner=u.name) storeNames,
                   (SELECT COUNT(*) FROM stores s WHERE s.owner=u.name) storeCount,
                   (SELECT COUNT(*) FROM product_orders o WHERE o.seller=u.name) sellOrders,
                   (SELECT IFNULL(SUM(o.amount),0) FROM product_orders o WHERE o.seller=u.name AND o.status='confirmed') sellSales,
                   (SELECT IFNULL(SUM(o.escrow_held),0) FROM product_orders o WHERE o.seller=u.name AND o.status='confirmed' AND o.escrow_held>0 AND o.settled=0) sellUnsettled,
                   (SELECT COUNT(*) FROM product_orders o WHERE o.buyer=u.name) buyOrders,
                   (SELECT IFNULL(SUM(o.amount),0) FROM product_orders o WHERE o.buyer=u.name AND o.status='confirmed') buySpent
            FROM users u WHERE u.name=?`, [target], (e, row) => {
        if (e) return res.status(500).json({ error: e.message });
        if (!row) return res.status(404).json({ error: '회원이 없습니다.' });
        let clinics = []; try { clinics = JSON.parse(row.partner_clinics || '[]') || []; } catch (_) {}
        db.all(`SELECT name, realname, phone, email, shipping_address, biz_addr, biz_company, biz_no, biz_ceo, IFNULL(business_type,'individual') business_type FROM users`, [], (e2, users) => {
            db.all(`SELECT owner, name FROM stores`, [], (e3, stores) => {
                const storeNamesN = {}, storeNamesRaw = {};
                (stores || []).forEach(st => { if (st.owner) { (storeNamesN[st.owner] = storeNamesN[st.owner] || []).push(_normTxt(st.name)); storeNamesRaw[st.owner] = storeNamesRaw[st.owner] ? (storeNamesRaw[st.owner] + ', ' + st.name) : st.name; } });
                const out = clinics.map(c => {
                    const um = c.memberId ? (users || []).find(u => u.name === c.memberId) : null;
                    const linkedInfo = um ? { name: um.name, bizName: (um.biz_company || um.realname || um.name), phone: um.phone || '', addr: (um.biz_addr || um.shipping_address || ''), bizNo: um.biz_no || '', ceo: um.biz_ceo || '', email: um.email || '', business_type: um.business_type || '', storeName: (storeNamesRaw[um.name] || '') } : null;
                    const candidates = _clinicCandidatesFull(c, users || [], storeNamesN, storeNamesRaw, target);
                    return Object.assign({}, c, { linked: !!um, linkedInfo, candidates });
                });
                const member = {
                    name: row.name, bizName: (row.biz_company || row.realname || row.name), business_type: row.business_type,
                    realname: row.realname || '', phone: row.phone || '', office_phone: row.office_phone || '', postal_code: row.postal_code || '', email: row.email || '', shipping_address: row.shipping_address || '',
                    biz_no: row.biz_no || '', biz_company: row.biz_company || '', biz_ceo: row.biz_ceo || '', biz_addr: row.biz_addr || '',
                    biz_industry: row.biz_industry || '', biz_item: row.biz_item || '', tax_email: row.tax_email || '',
                    bank: row.bank || '', account: row.account || '', balance: row.balance || 0, license_no: row.license_no || '',
                    mid: row.mid || '', mid_issued_at: row.mid_issued_at || '',
                    approval_status: row.approval_status, joined_at: row.terms_agreed_at || row.privacy_agreed_at || '',
                    storeNames: row.storeNames || '', storeCount: row.storeCount || 0,
                    sellOrders: row.sellOrders || 0, sellSales: row.sellSales || 0, sellUnsettled: row.sellUnsettled || 0,
                    buyOrders: row.buyOrders || 0, buySpent: row.buySpent || 0
                };
                res.json({ member, clinics: out });
            });
        });
    });
});
// 🏥 [영업관리] 회원의 거래처 정보 수정 — 관리자 또는 본인. (상대 거래처 정보/Admin 모두 수정 가능)
app.post('/api/admin/members/:name/clinics', (req, res) => {
    const sc = reqAdminOrOwner(req, res); if (!sc) return;
    const target = String(req.params.name || '').trim();
    if (!sc.isAdmin && sc.me !== target) return res.status(403).json({ error: '본인 거래처만 수정할 수 있습니다.' });
    const clinics = (Array.isArray(req.body.clinics) ? req.body.clinics : []).map(c => ({
        name: String(c.name || '').trim(), phone: String(c.phone || '').trim(), addr: String(c.addr || '').trim(),
        ceo: String(c.ceo || '').trim(), email: String(c.email || '').trim(), bizNo: String(c.bizNo || '').trim() || undefined, memberId: String(c.memberId || '').trim() || undefined
    })).filter(c => c.name || c.phone);
    if (clinics.some(c => c.name && !c.phone)) return res.status(400).json({ error: '거래처 전화번호를 입력해 주세요.' });
    db.get(`SELECT name FROM users WHERE name=?`, [target], (e, row) => {
        if (e) return res.status(500).json({ error: e.message });
        if (!row) return res.status(404).json({ error: '회원이 없습니다.' });
        db.run(`UPDATE users SET partner_clinics=? WHERE name=?`, [clinics.length ? JSON.stringify(clinics) : null, target], (ue) => {
            if (ue) return res.status(500).json({ error: ue.message });
            res.json({ success: true, count: clinics.length });
        });
    });
});
// 🧾 [영업관리] 회원 기본정보 수정 — 관리자 전용. (상호·성함·주소·우편번호·사무실전화·핸드폰·이메일·면허번호 등)
app.post('/api/admin/members/:name/info', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const target = String(req.params.name || '').trim();
    const b = req.body || {};
    // 수정 허용 컬럼 화이트리스트(컬럼명: 입력키)
    const map = {
        biz_company: 'biz_company', biz_ceo: 'biz_ceo', realname: 'realname',
        biz_addr: 'biz_addr', postal_code: 'postal_code', office_phone: 'office_phone',
        phone: 'phone', email: 'email', license_no: 'license_no',
        biz_no: 'biz_no', biz_industry: 'biz_industry', biz_item: 'biz_item', tax_email: 'tax_email',
        business_type: 'business_type'
    };
    const sets = [], params = [];
    Object.keys(map).forEach(col => { if (b[map[col]] != null) { sets.push(col + '=?'); params.push(String(b[map[col]]).trim()); } });
    // 🏷 MID는 별도 검증·관리(발급 수정 가능). 빈 문자열='해제'(재심사·결제차단), 유효값='발급완료'(승인·결제개방).
    const midProvided = Object.prototype.hasOwnProperty.call(b, 'mid');
    const midVal = midProvided ? String(b.mid || '').trim() : null;
    if (midProvided && midVal !== '' && !/^[A-Za-z0-9_\-]{3,40}$/.test(midVal)) {
        return res.status(400).json({ error: 'MID 형식이 올바르지 않습니다. (영문·숫자·_- 3~40자)' });
    }
    if (!sets.length && !midProvided) return res.status(400).json({ error: '수정할 항목이 없습니다.' });
    db.get(`SELECT name, mid, mid_issued_at FROM users WHERE name=?`, [target], (e, row) => {
        if (e) return res.status(500).json({ error: e.message });
        if (!row) return res.status(404).json({ error: '회원이 없습니다.' });
        if (midProvided) {
            if (midVal === '') {
                // 해제 — 결제 차단 + 심사 큐로 복귀(approval_status는 보존)
                sets.push('mid=NULL'); sets.push('mid_issued_at=NULL');
            } else {
                sets.push('mid=?'); params.push(midVal);
                // 최초 발급 시각만 기록(수정 시 기존 발급시각 보존)
                if (!row.mid) { sets.push('mid_issued_at=?'); params.push(new Date().toISOString()); }
                sets.push("approval_status='approved'");
            }
        }
        params.push(target);
        db.run(`UPDATE users SET ${sets.join(', ')} WHERE name=?`, params, function (ue) {
            if (ue) return res.status(500).json({ error: ue.message });
            res.json({ success: true, updated: sets.length, mid: midProvided ? (midVal || null) : undefined });
        });
    });
});
// 🧾 공급자(플랫폼) 정보 서버 영속화 — 항상 마지막 입력값 자동 저장(settings.tax_supplier JSON). 프런트 localStorage와 병행.
app.get('/api/tax/supplier', (req, res) => {
    db.get(`SELECT value FROM settings WHERE key='tax_supplier'`, [], (e, row) => {
        let obj = null; try { obj = row && row.value ? JSON.parse(row.value) : null; } catch (_) {}
        res.json({ supplier: obj });
    });
});
app.post('/api/tax/supplier', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const sup = req.body && req.body.supplier ? req.body.supplier : req.body;
    let json = ''; try { json = JSON.stringify(sup || {}); } catch (_) { json = ''; }
    db.run(`INSERT INTO settings(key,value) VALUES('tax_supplier',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value`, [json],
        (err) => err ? res.status(500).json({ error: err.message }) : res.json({ success: true }));
});
// Admin: 전체 업체 판매내역(월 선택)
app.get('/api/admin/tax/sales', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const month = String(req.query.month || '').slice(0, 7);
    let where = _salesWhere; const params = [];
    if (month) { where += ` AND substr(IFNULL(t.rawDate,t.date),1,7)=?`; params.push(month); }
    db.all(`SELECT t.id txId, t.seller, t.buyer, t.productName, t.amount, t.date, t.rawDate,
                   u.realname buyerRealname, u.email buyerEmail
            FROM transactions t LEFT JOIN users u ON t.buyer=u.name
            WHERE ${where} ORDER BY t.id DESC LIMIT 1000`, params, (err, rows) => err ? res.status(500).json({ error: err.message }) : res.json(rows || []));
});
// Admin: 상점별 정산(구매확정된 에스크로 주문 기준). 매출=확정·미정산 주문 합계, 결제수수료·지급액 계산.
//  admin_managed 상점만(escrow_held>0). 정산월=구매확정 귀속월(settle_month).
app.get('/api/admin/tax/settlement', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const month = String(req.query.month || '').slice(0, 7);
    const owner = String(req.query.owner || '').trim();   // 특정 대금지급처(상점주)만(선택)
    // 📅 정산예정일(지급 예정일) 기준 조회: dueFrom~dueTo(YYYY-MM-DD). today=1이면 '오늘까지 지급 대상'(오늘·경과).
    const dueFrom = String(req.query.dueFrom || '').slice(0, 10);
    let dueTo = String(req.query.dueTo || '').slice(0, 10);
    const todayOnly = String(req.query.today || '') === '1';
    if (todayOnly) { const d = new Date(Date.now() + 9 * 3600 * 1000); dueTo = d.toISOString().slice(0, 10); }   // KST 오늘
    _taxConfig((cfg) => {
        let where = `o.status='confirmed' AND o.escrow_held>0 AND o.settled=0`; const params = [];
        if (month) { where += ` AND o.settle_month=?`; params.push(month); }
        if (owner) { where += ` AND o.seller=?`; params.push(owner); }
        // 🧾 주문 건별로 조회 → 판매자(대금지급처)별로 그룹핑 + 각 주문을 items 라인으로(매출관리 표와 동일 상세)
        db.all(`SELECT o.id, o.txId, o.seller, o.escrow_held, o.created_at, o.confirmed_at, o.delivered_at, o.settle_month,
                    pr.name productName, o.buyer, (SELECT realname FROM users WHERE name=o.buyer) buyerRealname,
                    su.realname sellerRealname, su.biz_no su_bizno, su.biz_company su_company, su.biz_ceo su_ceo,
                    su.biz_addr su_addr, su.biz_industry su_industry, su.biz_item su_item, su.tax_email su_taxemail, su.email su_email,
                    su.bank su_bank, su.account su_account, IFNULL(su.business_type,'individual') su_btype, su.phone su_phone,
                    s.id storeId, s.name storeName, s.bizNo storeBizNo, IFNULL(s.admin_managed,0) storeManaged,
                    t.rawDate txDate
                FROM product_orders o
                LEFT JOIN products pr ON pr.id = o.productId
                LEFT JOIN products p ON p.id = o.productId
                LEFT JOIN stores s ON p.storeId = s.id
                LEFT JOIN users su ON su.name = o.seller
                LEFT JOIN transactions t ON t.id = o.txId
                WHERE ${where} ORDER BY o.seller ASC, o.confirmed_at ASC, o.id ASC`, params, (err, rows) => {
            if (err) return res.status(500).json({ error: err.message });
            const nowISO = new Date().toISOString();
            const map = new Map();
            (rows || []).forEach(r => {
                let v = map.get(r.seller);
                if (!v) {
                    v = {
                        seller: r.seller, count: 0, salesTotal: 0, fee: 0, vat: 0, payFee: 0, payout: 0,
                        bizName: (r.su_company && r.su_company.trim()) || (r.sellerRealname && r.sellerRealname.trim()) || (r.storeName || '') || r.seller,
                        bizNo: r.su_bizno || r.storeBizNo || '',
                        bizCeo: r.su_ceo || r.sellerRealname || '', bizAddr: r.su_addr || '', bizIndustry: r.su_industry || '', bizItem: r.su_item || '', taxEmail: r.su_taxemail || r.su_email || '',
                        bank: r.su_bank || '', account: r.su_account || '', businessType: r.su_btype || '', phone: r.su_phone || '',
                        storeIds: '', brands: '', firstConfirmedAt: r.confirmed_at || '', firstDeliveredAt: r.delivered_at || '',
                        items: [], _brandSet: new Set()
                    };
                    map.set(r.seller, v);
                }
                const amt = Number(r.escrow_held) || 0;
                const c = _settleCalc(amt, cfg);
                v.count++; v.salesTotal += amt; v.fee += c.fee; v.vat += c.vat; v.payFee += c.payFee; v.payout += c.payout;
                if (r.storeName) v._brandSet.add(r.storeName);
                if (r.confirmed_at && (!v.firstConfirmedAt || r.confirmed_at < v.firstConfirmedAt)) v.firstConfirmedAt = r.confirmed_at;
                if (r.delivered_at && (!v.firstDeliveredAt || r.delivered_at < v.firstDeliveredAt)) v.firstDeliveredAt = r.delivered_at;
                const itemDue = _settleDueISO(r.confirmed_at, r.delivered_at);
                v.items.push({
                    orderId: r.id, txId: r.txId || null, orderDate: r.txDate || r.confirmed_at || r.created_at || '',
                    productName: r.productName || ('주문 #' + r.id), buyer: r.buyer || '', buyerRealname: r.buyerRealname || '',
                    storeName: r.storeName || '', storeManaged: !!r.storeManaged, amount: amt, fee: c.fee, vat: c.vat, payFee: c.payFee, payout: c.payout,
                    remain: amt, settleDueAt: itemDue || '', settledAt: ''
                });
            });
            let vendors = Array.from(map.values()).map(v => {
                v.brands = Array.from(v._brandSet).join(', '); delete v._brandSet;
                const settleDue = _settleDueISO(v.firstConfirmedAt, v.firstDeliveredAt);
                v.settleDueAt = settleDue || ''; v.settleDueDate = settleDue ? settleDue.slice(0, 10) : ''; v.settleDuePassed = settleDue ? (settleDue <= nowISO) : false;
                v.commissionTotal = v.fee; v.vatOnFees = v.vat;   // 하위호환
                return v;
            });
            // 📅 정산예정일(지급예정일) 기간 필터 — JS에서 date만 비교
            if (dueFrom) vendors = vendors.filter(v => v.settleDueDate && v.settleDueDate >= dueFrom);
            if (dueTo) vendors = vendors.filter(v => v.settleDueDate && v.settleDueDate <= dueTo);
            // 지급예정일 오름차순(임박순) → 일별 지급 계획 보기 편하게
            vendors.sort((a, b) => String(a.settleDueDate || '9999').localeCompare(String(b.settleDueDate || '9999')) || (b.payout - a.payout));
            const adminRevenue = vendors.reduce((s, v) => s + (v.payFee || 0), 0);   // 거래 수수료 = Admin 매출
            const totalPayout = vendors.reduce((s, v) => s + (v.payout || 0), 0);    // 지급해야 할 총액
            const totalSales = vendors.reduce((s, v) => s + (v.salesTotal || 0), 0);
            res.json({ month, config: cfg, vendors, adminRevenue, totalPayout, totalSales, count: vendors.length });
        });
    });
});
// 🏪 [서브 가맹점] 상점 운영자 본인 세무·정산 요약 — 배민 '사장님 광장'처럼 본인 수수료 세금계산서 + 월별 정산 내역을 조회.
//   플랫폼(공급자)이 가맹점(공급받는자)에게 발행한 '플랫폼 이용 수수료' 세금계산서 = 가맹점의 매입세금계산서(부가세 매입세액공제 자료).
app.get('/api/my/tax/summary', (req, res) => {
    const me = requireUser(req, res); if (!me) return;
    // 귀속월 파싱(ISO "2026-09-.." / 한국어 로케일 "2026. 9. .." 모두 지원)
    const _ymOf = (s) => { if (!s) return ''; s = String(s); const m = s.match(/(\d{4})[.\-/\s]+(\d{1,2})/); return m ? (m[1] + '-' + String(+m[2]).padStart(2, '0')) : s.slice(0, 7); };
    _taxConfig((cfg) => {
        // 💰 에스크로에 잡힌(=구매자 결제 완료) 모든 진행 주문 포함: 결제완료(approved)·배송중·배송완료·구매확정·정산완료.
        //   settled=1 이면 '지급완료', 아니면 '정산 예정(대기)'.
        db.all(`SELECT o.escrow_held, o.status, o.settled, o.settled_at, o.settle_month, o.confirmed_at, o.created_at
                FROM product_orders o WHERE o.seller=? AND o.escrow_held>0 AND o.status IN ('approved','shipping','delivered','confirmed','settled')`, [me], (e, orders) => {
            if (e) return res.status(500).json({ error: e.message });
            orders = orders || [];
            const byMonth = {};
            let totSales = 0, totFee = 0, totPayout = 0, totPaid = 0, cnt = 0, paidCnt = 0;
            orders.forEach(o => {
                const amt = Number(o.escrow_held) || 0; const c = _settleCalc(amt, cfg);
                const mkey = o.settle_month || _ymOf(o.confirmed_at) || _ymOf(o.created_at) || '기타';
                const m = byMonth[mkey] || (byMonth[mkey] = { month: mkey, count: 0, sales: 0, fee: 0, payout: 0, paidCount: 0, paidAmount: 0, lastPaidAt: '' });
                m.count++; m.sales += amt; m.fee += c.payFee; m.payout += c.payout;
                totSales += amt; totFee += c.payFee; totPayout += c.payout; cnt++;
                if (o.settled) { m.paidCount++; m.paidAmount += c.payout; paidCnt++; totPaid += c.payout; if (o.settled_at && o.settled_at > m.lastPaidAt) m.lastPaidAt = o.settled_at; }
            });
            const months = Object.values(byMonth).sort((a, b) => String(b.month).localeCompare(String(a.month)));
            db.all(`SELECT id, invoiceNo, issueStatus, ntsStatus, supplierName, supplierBizNo, recipientName, recipientBizNo, supplyAmount, taxAmount, totalAmount, invoiceType, batchMonth, created_at, payload
                    FROM tax_invoices WHERE seller=? ORDER BY id DESC LIMIT 300`, [me], (e2, inv) => {
                const invoices = (inv || []).map(r => { let p = {}; try { p = JSON.parse(r.payload || '{}'); } catch (_) {} return {
                    id: r.id, invoiceNo: r.invoiceNo, issueStatus: r.issueStatus, ntsStatus: r.ntsStatus,
                    supplierName: r.supplierName, supplierBizNo: r.supplierBizNo, recipientName: r.recipientName, recipientBizNo: r.recipientBizNo,
                    supplyAmount: r.supplyAmount, taxAmount: r.taxAmount, totalAmount: r.totalAmount, invoiceType: r.invoiceType, batchMonth: r.batchMonth, created_at: r.created_at, payloadObj: p
                }; });
                res.json({ config: cfg, months, invoices, totals: { count: cnt, sales: totSales, fee: totFee, payout: totPayout, paidCount: paidCnt, paid: totPaid, unpaid: totPayout - totPaid } });
            });
        });
    });
});
// Admin: 정산 완료(settled=1) 상점별 목록 — 세금계산서 발행 대상. settlement과 동일 그룹/계산, settled=1 기준.
app.get('/api/admin/tax/settled', (req, res) => {
    const sc = reqAdminOrOwner(req, res); if (!sc) return;
    const month = String(req.query.month || '').slice(0, 7);
    // 상점주(비관리자)는 owner 파라미터와 무관하게 '본인'으로 강제 스코프
    const owner = sc.isAdmin ? String(req.query.owner || '').trim() : sc.me;
    const from = String(req.query.from || '').slice(0, 10);   // 기간(YYYY-MM-DD)
    const to = String(req.query.to || '').slice(0, 10);
    // 🧾 all=1 → '모든 업체'(구매확정=수수료 확정된 모든 거래, 정산여부·발행여부 무관). 기본은 정산완료 미발행만.
    const allMode = String(req.query.all || '') === '1';
    const dateCol = allMode ? 'o.confirmed_at' : 'o.settled_at';
    _taxConfig((cfg) => {
        let where; const params = [];
        if (allMode) { where = `o.escrow_held>0 AND o.confirmed_at IS NOT NULL`; }
        else { where = `o.settled=1 AND o.escrow_held>0`; }
        // 기간(from/to) 우선, 없으면 월 기준
        if (from || to) {
            if (from) { where += ` AND date(${dateCol}) >= date(?)`; params.push(from); }
            if (to) { where += ` AND date(${dateCol}) <= date(?)`; params.push(to); }
        } else if (month) {
            if (allMode) { where += ` AND strftime('%Y-%m', o.confirmed_at)=?`; params.push(month); }
            else { where += ` AND o.settle_month=?`; params.push(month);
                // ✅ (기본 모드만) 이미 세금계산서 발행한 업체는 '발행 대상'에서 제외
                where += ` AND o.seller NOT IN (SELECT seller FROM tax_invoices WHERE batchMonth=? AND (issueStatus IS NULL OR issueStatus NOT IN ('canceled','error')))`; params.push(month);
            }
        }
        if (owner) { where += ` AND o.seller=?`; params.push(owner); }
        // 🧾 [배민식 서브가맹점] 정산완료 '주문 건별'로 조회 → 각 업체(seller)의 거래 항목을 세금계산서 품목 라인으로 노출.
        db.all(`SELECT o.id, o.seller, o.escrow_held, o.settled_at, o.settle_month, o.confirmed_at, o.buyer,
                    pr.name productName,
                    (SELECT realname FROM users WHERE name=o.buyer) buyerRealname,
                    su.realname sellerRealname, su.biz_no su_bizno, su.biz_company su_company, su.biz_ceo su_ceo,
                    su.biz_addr su_addr, su.biz_industry su_industry, su.biz_item su_item, su.tax_email su_taxemail, su.email su_email,
                    su.bank su_bank, su.account su_account,
                    s.id storeId, s.name storeName, s.bizNo storeBizNo
                FROM product_orders o
                LEFT JOIN products pr ON pr.id = o.productId
                LEFT JOIN products p ON p.id = o.productId
                LEFT JOIN stores s ON p.storeId = s.id
                LEFT JOIN users su ON su.name = o.seller
                WHERE ${where} ORDER BY o.seller ASC, o.settled_at DESC, o.id DESC`, params, (err, rows) => {
            if (err) return res.status(500).json({ error: err.message });
            rows = rows || [];
            // seller별 그룹핑 + 주문 건별 수수료(세금계산서 품목)
            const map = new Map();
            rows.forEach(r => {
                let v = map.get(r.seller);
                if (!v) {
                    v = {
                        seller: r.seller, count: 0, salesTotal: 0, fee: 0, vat: 0, payFee: 0, payout: 0, settledAt: '',
                        bizName: (r.su_company && r.su_company.trim()) || (r.sellerRealname && r.sellerRealname.trim()) || (r.storeName || '') || r.seller,
                        bizNo: r.su_bizno || r.storeBizNo || '',
                        bizCeo: r.su_ceo || r.sellerRealname || '', bizAddr: r.su_addr || '', bizIndustry: r.su_industry || '', bizItem: r.su_item || '',
                        taxEmail: r.su_taxemail || r.su_email || '', bank: r.su_bank || '', account: r.su_account || '', storeIds: '', brands: '', items: [], _brandSet: new Set(), _storeSet: new Set()
                    };
                    map.set(r.seller, v);
                }
                const amt = Number(r.escrow_held) || 0;
                const c = _settleCalc(amt, cfg);   // 주문 건별 수수료(공급가=fee, 세액=vat, 합계=payFee)
                v.count++; v.salesTotal += amt; v.fee += c.fee; v.vat += c.vat; v.payFee += c.payFee; v.payout += c.payout;
                if (r.settled_at && (!v.settledAt || r.settled_at > v.settledAt)) v.settledAt = r.settled_at;
                if (r.storeName) v._brandSet.add(r.storeName);
                if (r.storeId) v._storeSet.add(r.storeId);
                v.items.push({
                    orderId: r.id, productName: r.productName || ('주문 #' + r.id), buyer: r.buyer || '', buyerRealname: r.buyerRealname || '',
                    storeName: r.storeName || '', amount: amt, fee: c.fee, vat: c.vat, payFee: c.payFee, payout: c.payout,
                    settledAt: r.settled_at || '', settleMonth: r.settle_month || '', confirmedAt: r.confirmed_at || ''
                });
            });
            const vendors = Array.from(map.values()).map(v => {
                v.brands = Array.from(v._brandSet).join(', ');
                v.storeIds = Array.from(v._storeSet).join(',');
                delete v._brandSet; delete v._storeSet;
                // 하위호환 별칭(기존 프론트 필드명)
                v.commissionTotal = v.fee; v.vatOnFees = v.vat;
                return v;
            }).sort((a, b) => b.salesTotal - a.salesTotal);
            const adminRevenue = vendors.reduce((s, v) => s + (v.payFee || 0), 0);
            res.json({ month, config: cfg, vendors, adminRevenue });
        });
    });
});
// ── [펌뱅킹/오픈뱅킹 이체 어댑터 seam] ───────────────────────────────────────
//  정산금(payout)을 판매자 등록계좌로 실제 이체. provider별 분기. 🔐 인증키/시크릿은 환경변수 전용.
//  반환 {ok, status('paid'|'failed'), ref(은행 거래고유번호), error}. mock은 '기록만'(운영자 수동이체 전제)로 paid 처리.
async function _bankTransfer({ bank, account, holder, amount, memo, payoutId }) {
    if (BANK_PROVIDER === 'openbanking') return _bankOpenBanking({ bank, account, holder, amount, memo, payoutId });
    if (BANK_PROVIDER === 'firmbanking') return _bankFirmBanking({ bank, account, holder, amount, memo, payoutId });
    return { ok: true, status: 'paid', ref: 'MOCK-' + Date.now() };   // mock: 실 이체 없음(운영자 수동 송금 전제)
}
// 🏦 [금결원 오픈뱅킹] 설계: 토큰(client_credentials 2-legged) → 출금이체(POST /v2.0/transfer/withdraw/fin_num) → 입금이체(/deposit).
//   필요: 이용기관 등록·출금계좌(모계좌) 등록·일/건 한도. 🔐 OPENBANKING_CLIENT_ID/SECRET/ACCESS_TOKEN·출금계좌 fintech_use_num 은 env.
//   ⚠ 실호출은 계약·키 수령 후 구현. 현재는 미구현 명시 에러(사일런트 성공 금지).
async function _bankOpenBanking(_p) {
    if (!process.env.OPENBANKING_CLIENT_ID || !process.env.OPENBANKING_CLIENT_SECRET) return { ok: false, status: 'failed', code: 'CONFIG', retryable: false, error: '[설정 누락] 오픈뱅킹 미설정(OPENBANKING_CLIENT_ID/SECRET env).' };
    // TODO(오픈뱅킹): ①토큰 ②예금주조회(inquiry/receive) ③출금이체(모계좌→) ④입금이체(→판매자계좌) ⑤결과 ref 반환.
    return { ok: false, status: 'failed', code: 'CONFIG', retryable: false, error: '[설정 누락] 오픈뱅킹 이체 미구현 — 이용기관 등록·키 수령 후 구현.' };
}
// 🏦 [은행 펌뱅킹] 판매자 등록계좌로 '실계좌 자동이체'. 실무상 펌뱅킹 중계사/은행 게이트웨이(HTTP)를 통해 이체 전문을 전송한다.
//   계약처(은행/중계사: 웹케시·더존·코밴 등)마다 규격이 달라, 엔드포인트·인증·응답코드를 모두 env로 설정 가능하게 범용 어댑터로 구성.
//   🔐 인증값(이체전용 비밀번호·기관키·서명키)은 env 전용(프론트/DB 금지). 계약처 엔드포인트만 넣으면 실송금 동작.
//   요청(JSON) 기본 스키마(계약처에 맞춰 조정 가능): { requestId, bankCode, account, accountHolder, amount, memo, transferPw?, apiKey? }
//   응답 성공 판정: HTTP 2xx + (resultCode===FIRMBANKING_OK_CODE || success===true || status==='paid'). ref=이체고유번호.
//   멱등: requestId(=payoutId 기반)로 중복이체 방지(중계사측도 동일 requestId 재요청은 1회만 처리하도록 계약).
//   은행명→표준코드 매핑(_firmBankCode). 이미 숫자코드로 등록돼 있으면 그대로 사용.
const _FIRM_BANK_CODES = { '국민':'004','KB':'004','KB국민':'004','신한':'088','우리':'020','기업':'003','IBK':'003','IBK기업':'003','농협':'011','NH':'011','NH농협':'011','하나':'081','KEB':'081','KEB하나':'081','SC':'023','SC제일':'023','씨티':'027','한국씨티':'027','카카오뱅크':'090','카카오':'090','케이뱅크':'089','토스뱅크':'092','토스':'092','새마을':'045','새마을금고':'045','우체국':'071','수협':'007','대구':'031','iM뱅크':'031','부산':'032','경남':'039','광주':'034','전북':'037','제주':'035','산업':'002','KDB':'002','KDB산업':'002','저축은행':'050','신협':'048' };
function _firmBankCode(bank) {
    const key = String(bank || '').trim();
    if (!key) return '';
    if (/^\d{3}$/.test(key)) return key;                 // 이미 3자리 은행코드면 그대로
    if (_FIRM_BANK_CODES[key]) return _FIRM_BANK_CODES[key];
    for (const k in _FIRM_BANK_CODES) { if (key.indexOf(k) >= 0) return _FIRM_BANK_CODES[k]; }
    return key;                                          // 못 찾으면 원문(계약처가 은행명 입력을 받는 경우 대비)
}
// 🏷 [이체 실패 유형] 계약처 응답을 유형으로 분류해, 운영자가 '재시도하면 되는 건지 사람이 손봐야 하는 건지'를 바로 알게 한다.
//   retry=false 유형은 재시도해도 결과가 같다(계좌 재등록·설정 수정·한도 상향 등 사람 조치 필요) → 재시도 버튼을 막는다.
const _FIRM_FAIL = {
    LIMIT:             { label: '한도초과',        retry: true,  hint: '이체 한도(건당/일일)를 넘었습니다. 한도 상향 또는 익일 재시도.' },
    INSUFFICIENT:      { label: '출금계좌 잔액부족', retry: true,  hint: '플랫폼 출금(모)계좌 잔액이 부족합니다. 입금 후 재시도하세요.' },
    ACCOUNT_SUSPENDED: { label: '거래중지계좌',     retry: false, hint: '수취계좌가 거래중지/지급정지/압류/휴면 상태입니다. 판매자에게 다른 계좌 등록을 요청하세요.' },
    ACCOUNT_INVALID:   { label: '계좌오류',        retry: false, hint: '없는 계좌이거나 해지된 계좌입니다. 판매자 계좌정보를 다시 받아 등록하세요.' },
    HOLDER_MISMATCH:   { label: '예금주 불일치',    retry: false, hint: '등록 예금주와 실제 예금주가 다릅니다. 오지급 방지를 위해 이체하지 않았습니다.' },
    AUTH:              { label: '인증/권한 오류',   retry: false, hint: '기관키·이체전용 비밀번호·서명키(env)나 계약 권한을 확인하세요.' },
    CONFIG:            { label: '설정 누락',       retry: false, hint: '펌뱅킹 환경변수(FIRMBANKING_*)를 서버에 설정해야 합니다.' },
    PARAM:             { label: '요청값 오류',     retry: false, hint: '은행/계좌번호/금액 값을 확인하세요.' },
    NETWORK:           { label: '통신 오류',       retry: true,  hint: '게이트웨이에 요청이 닿지 않았습니다(미전송). 재시도 가능합니다.' },
    UNKNOWN_RESULT:    { label: '결과 불명',       retry: false, hint: '⚠ 요청은 전송됐으나 결과를 못 받았습니다. 중복이체 위험 — 계약처 거래조회로 실제 이체 여부를 확인한 뒤 처리하세요.' },
    UNKNOWN:           { label: '이체 실패',       retry: true,  hint: '계약처 응답 메시지를 확인하세요.' }
};
function _firmFailInfo(code) { return _FIRM_FAIL[String(code || 'UNKNOWN')] || _FIRM_FAIL.UNKNOWN; }
function _firmFail(code, msg) { const i = _firmFailInfo(code); return { ok: false, status: 'failed', code: code, retryable: i.retry, error: '[' + i.label + '] ' + String(msg || '').slice(0, 200) }; }
// 응답코드/메시지 → 유형 추정. 계약처마다 코드체계가 달라 코드와 메시지 키워드를 함께 본다.
function _firmErrClass(code, msg) {
    const s = (String(code || '') + ' ' + String(msg || '')).toLowerCase();
    if (/중복|duplicate|이미\s*(처리|접수)|already/.test(s)) return 'UNKNOWN_RESULT';       // 멱등키 중복 = 앞선 요청이 접수됨 → 거래조회로 확인
    if (/예금주|성명|실명|holder|depositor|name.?mismatch|불일치/.test(s)) return 'HOLDER_MISMATCH';
    if (/거래\s*중지|지급\s*정지|압류|사고|휴면|dormant|suspend|block|freeze|restrict/.test(s)) return 'ACCOUNT_SUSPENDED';
    if (/없는\s*계좌|미등록\s*계좌|유효하지|해지|폐쇄|invalid.?account|account.?not.?found|closed/.test(s)) return 'ACCOUNT_INVALID';
    if (/한도|limit|exceed/.test(s)) return 'LIMIT';
    if (/잔액|부족|insufficient|balance/.test(s)) return 'INSUFFICIENT';
    if (/비밀번호|인증|권한|서명|signature|unauthorized|forbidden|auth/.test(s)) return 'AUTH';
    return 'UNKNOWN';
}
// 공통 헤더(인증/서명). signBase가 있으면 HMAC-SHA256 서명 헤더를 붙인다.
function _firmHeaders(signBase) {
    const h = { 'Content-Type': 'application/json' };
    if (process.env.FIRMBANKING_API_KEY) h['Authorization'] = 'Bearer ' + process.env.FIRMBANKING_API_KEY;
    if (process.env.FIRMBANKING_SIGN_KEY && signBase) {
        try { const crypto = require('crypto'); h['X-Signature'] = crypto.createHmac('sha256', process.env.FIRMBANKING_SIGN_KEY).update(String(signBase)).digest('hex'); } catch (_) {}
    }
    return h;
}
// 공통 POST(JSON). ⚠ '타임아웃(요청은 갔을 수 있음)'과 '연결 실패(요청이 안 감)'를 구분해 돌려준다 — 결과불명 판정의 근거.
async function _firmPost(url, body, headers, timeoutMs) {
    const ctrl = new AbortController(); const to = setTimeout(() => { try { ctrl.abort(); } catch (_) {} }, timeoutMs || 30000);
    try {
        const r = await fetch(url, { method: 'POST', headers: headers, body: JSON.stringify(body), signal: ctrl.signal });
        const txt = await r.text(); let d = {}; try { d = JSON.parse(txt || '{}'); } catch (_) {}
        return { sent: true, ok: r.ok, httpStatus: r.status, data: d, text: txt };
    } catch (ex) {
        const aborted = !!(ex && (ex.name === 'AbortError' || /abort/i.test(String((ex && ex.message) || ''))));
        return { sent: aborted, ok: false, aborted: aborted, error: String((ex && ex.message) || ex) };
    } finally { clearTimeout(to); }
}
// 이름 비교 키 — 은행 응답 '홍길동' vs 등록 '홍길동(○○치과)' 같은 변형을 흡수(공백/괄호/구두점 제거).
function _nameKey(s) { return String(s || '').replace(/[\s()\[\]\-_.·,]/g, '').toLowerCase(); }
// 🔎 [예금주 조회] 선택 — FIRMBANKING_VERIFY_ENDPOINT 설정 시 이체 전에 수취계좌 예금주를 조회해 등록 예금주와 대조한다.
//   오지급(엉뚱한 계좌 송금)은 회수가 매우 어렵다 → 불일치·조회실패면 이체하지 않는다.
async function _firmVerifyHolder({ bankCode, account, holder, requestId }) {
    const ep = process.env.FIRMBANKING_VERIFY_ENDPOINT;
    if (!ep) return { ok: true, skipped: true };
    const body = { requestId: 'VR' + requestId, bankCode: bankCode, account: account };
    if (process.env.FIRMBANKING_API_KEY) body.apiKey = process.env.FIRMBANKING_API_KEY;
    const r = await _firmPost(ep, body, _firmHeaders(requestId + '|' + bankCode + '|' + account), 15000);
    if (!r.ok) return { ok: false, code: 'NETWORK', error: '예금주 조회 실패(' + String(r.error || r.httpStatus || '').slice(0, 80) + ') — 오지급 방지를 위해 이체를 중단했습니다.' };
    const d = r.data || {}; const dd = d.data || {};
    const found = d.accountHolder || d.holderName || d.depositorName || d.acctHolder || d.name || dd.accountHolder || dd.holderName || '';
    if (!found) return { ok: false, code: 'ACCOUNT_INVALID', error: '예금주 조회 결과가 비어 있습니다(없는 계좌 가능). 계좌정보를 확인하세요.' };
    if (_nameKey(found) !== _nameKey(holder)) return { ok: false, code: 'HOLDER_MISMATCH', error: '예금주 불일치 — 등록 "' + holder + '" / 실제 "' + found + '"' };
    return { ok: true, holder: String(found) };
}
// 🔎 [거래조회] 선택 — FIRMBANKING_STATUS_ENDPOINT 설정 시 '결과 불명'(타임아웃·중복접수)에서 실제 이체 여부를 멱등키로 확인한다.
async function _firmQueryStatus(requestId) {
    const ep = process.env.FIRMBANKING_STATUS_ENDPOINT;
    if (!ep) return { known: false };
    const body = { requestId: requestId };
    if (process.env.FIRMBANKING_API_KEY) body.apiKey = process.env.FIRMBANKING_API_KEY;
    const r = await _firmPost(ep, body, _firmHeaders(requestId), 15000);
    if (!r.ok) return { known: false };
    const d = r.data || {};
    const st = String(d.status || d.tranStatus || d.resultStatus || '').toLowerCase();
    const okCode = String(process.env.FIRMBANKING_OK_CODE || '0000');
    const code = String(d.resultCode || d.rpcd || d.code || d.resCd || '');
    if (st === 'paid' || st === 'success' || st === 'completed' || d.paid === true || (code && code === okCode && st !== 'failed')) {
        return { known: true, paid: true, ref: String(d.ref || d.tranNo || d.txId || d.bankTranId || requestId) };
    }
    if (st === 'notfound' || st === 'none' || d.found === false) return { known: true, paid: false, notSent: true };
    if (st === 'failed' || st === 'error' || st === 'canceled') return { known: true, paid: false, message: String(d.resultMsg || d.message || d.resMsg || '') };
    return { known: false };
}
// 📊 금일(KST) 펌뱅킹 이체 성공 누계 — 일 이체한도 사전 체크용.
function _kstDayStartIso() { const k = new Date(Date.now() + 9 * 3600000); return new Date(Date.UTC(k.getUTCFullYear(), k.getUTCMonth(), k.getUTCDate()) - 9 * 3600000).toISOString(); }
function _firmPaidTodaySum() {
    return new Promise((resolve) => {
        db.get(`SELECT COALESCE(SUM(amount),0) AS s FROM payouts WHERE provider='firmbanking' AND status='paid' AND COALESCE(paid_at, rawDate) >= ?`, [_kstDayStartIso()], (e, r) => resolve((r && r.s) || 0));
    });
}
async function _bankFirmBanking({ bank, account, holder, amount, memo, payoutId }) {
    const ep = process.env.FIRMBANKING_ENDPOINT;
    if (!ep) return _firmFail('CONFIG', '펌뱅킹 미설정(FIRMBANKING_ENDPOINT env). 중계사/은행 이체 게이트웨이 URL을 설정하세요.');
    const bankCode = _firmBankCode(bank);
    const acct = String(account || '').replace(/[^0-9]/g, '');
    const amt = Math.round(Number(amount) || 0);
    if (!bankCode || !acct || !(amt > 0)) return _firmFail('PARAM', '펌뱅킹 이체 파라미터 오류(은행/계좌/금액 확인).');
    // 🔑 멱등키는 payout 1건당 '고정'(PO{id}) — 재시도해도 같은 키라 계약처에서 중복이체가 걸러진다.
    //    (키에 타임스탬프를 섞으면 재시도마다 새 거래가 되어 이중지급 위험이 생긴다.)
    const requestId = 'PO' + (payoutId || ('X' + Date.now()));
    try {
        // 🚧 사전 한도 체크 — 은행이 거절하기 전에 우리가 먼저 막아 원인이 분명한 실패기록을 남긴다.
        const maxTx = Math.round(Number(process.env.FIRMBANKING_MAX_AMOUNT || 0));
        if (maxTx > 0 && amt > maxTx) return _firmFail('LIMIT', '건당 이체한도 초과 — 요청 ' + amt.toLocaleString() + '원 > 한도 ' + maxTx.toLocaleString() + '원.');
        const dailyLimit = Math.round(Number(process.env.FIRMBANKING_DAILY_LIMIT || 0));
        if (dailyLimit > 0) {
            const used = await _firmPaidTodaySum();
            if (used + amt > dailyLimit) return _firmFail('LIMIT', '일일 이체한도 초과 — 금일 누계 ' + used.toLocaleString() + '원 + 요청 ' + amt.toLocaleString() + '원 > 한도 ' + dailyLimit.toLocaleString() + '원.');
        }
        // 🔎 예금주 조회(설정 시) — 불일치/없는 계좌면 송금하지 않는다.
        const vr = await _firmVerifyHolder({ bankCode: bankCode, account: acct, holder: String(holder || ''), requestId: requestId });
        if (!vr.ok) return _firmFail(vr.code || 'HOLDER_MISMATCH', vr.error || '예금주 확인 실패');
        const body = {
            requestId: requestId,
            bankCode: bankCode,
            account: acct,
            accountHolder: String(holder || '').slice(0, 20),
            amount: amt,
            memo: String(memo || '').replace(/[\r\n]/g, ' ').slice(0, 20)
        };
        // 🏦 출금 모계좌(플랫폼 주거래, 예: 우리은행) — 계약처 API가 요구하면 env로 전달. (은행코드 자동매핑)
        if (process.env.FIRMBANKING_WITHDRAW_BANK) body.withdrawBankCode = _firmBankCode(process.env.FIRMBANKING_WITHDRAW_BANK);
        if (process.env.FIRMBANKING_WITHDRAW_ACCOUNT) body.withdrawAccount = String(process.env.FIRMBANKING_WITHDRAW_ACCOUNT).replace(/[^0-9]/g, '');
        if (process.env.FIRMBANKING_TRANSFER_PW) body.transferPw = process.env.FIRMBANKING_TRANSFER_PW;   // 이체전용 비밀번호(계약처 요구 시)
        if (process.env.FIRMBANKING_API_KEY) body.apiKey = process.env.FIRMBANKING_API_KEY;               // 기관키(계약처 요구 시)
        const headers = _firmHeaders(requestId + '|' + bankCode + '|' + acct + '|' + amt);
        const r = await _firmPost(ep, body, headers, 30000);
        if (r.aborted) {
            // ⏱ 타임아웃: 은행에 닿았는지 알 수 없다 → 거래조회로 확정 시도, 실패하면 '결과 불명'으로 두고 재시도를 막는다(중복이체 방지).
            const q = await _firmQueryStatus(requestId);
            if (q.known && q.paid) return { ok: true, status: 'paid', code: null, retryable: false, ref: q.ref };
            if (q.known && q.notSent) return _firmFail('NETWORK', '이체요청 타임아웃 — 거래조회 결과 미접수로 확인됨(재시도 가능).');
            return _firmFail('UNKNOWN_RESULT', '이체요청 타임아웃(30초). 멱등키 ' + requestId + ' 로 계약처 거래조회 후 처리하세요.');
        }
        if (!r.sent) return _firmFail('NETWORK', '게이트웨이 연결 실패: ' + String(r.error || '').slice(0, 140));
        const d = r.data || {};
        const okCode = String(process.env.FIRMBANKING_OK_CODE || '0000');
        const code = String(d.resultCode || d.rpcd || d.code || d.resCd || '');
        const success = r.ok && (code === okCode || d.success === true || String(d.status || '').toLowerCase() === 'paid');
        if (success) return { ok: true, status: 'paid', code: null, retryable: false, ref: String(d.ref || d.tranNo || d.txId || d.bankTranId || requestId) };
        const msg = (d.resultMsg || d.message || d.resMsg || ('펌뱅킹 응답 오류 ' + (code || r.httpStatus || ''))).toString().slice(0, 200);
        let cls = (r.httpStatus === 401 || r.httpStatus === 403) ? 'AUTH' : _firmErrClass(code, msg);
        if (cls === 'UNKNOWN_RESULT') {        // 중복접수 응답 → 거래조회로 확정 시도
            const q = await _firmQueryStatus(requestId);
            if (q.known && q.paid) return { ok: true, status: 'paid', code: null, retryable: false, ref: q.ref };
            if (q.known && q.notSent) cls = 'UNKNOWN';
        }
        return _firmFail(cls, msg + (code ? ' (code=' + code + ')' : ''));
    } catch (ex) {
        return _firmFail('UNKNOWN', '펌뱅킹 처리 오류: ' + String((ex && ex.message) || ex).slice(0, 160));
    }
}
// 💸 [정산 자동 지급] 정산 실행 공용 헬퍼 — 확정·미정산 주문의 지급액(매출−결제수수료)을 에스크로(Admin 보관)에서 차감하고
//   판매자 '등록계좌로 직접 지급'(payouts 원장 기록). 인앱 잔액 적립 없음. 수수료는 Admin 수익으로 잔류. 주문 settled=1.
//   opts: { month?, orderIds?(제한), auto?(자동지급 여부) }. cb(err, {count, payout, ...}). 계좌 미등록이면 err.code='ACCOUNT_MISSING'(지급 보류, 에스크로 유지).
function _executeSettlement(seller, opts, cb) {
    opts = opts || {};
    _taxConfig((cfg) => {
        let where = `o.status='confirmed' AND o.escrow_held>0 AND o.settled=0 AND o.seller=?`; const params = [seller];
        if (opts.month) { where += ` AND o.settle_month=?`; params.push(opts.month); }
        if (opts.orderIds && opts.orderIds.length) { where += ` AND o.id IN (${opts.orderIds.map(() => '?').join(',')})`; params.push(...opts.orderIds); }
        db.all(`SELECT o.id, o.escrow_held, o.buyer, o.settle_month, pr.name AS productName FROM product_orders o LEFT JOIN products pr ON pr.id = o.productId WHERE ${where}`, params, (e, rows) => {
            if (e) return cb && cb(e);
            if (!rows || !rows.length) return cb && cb(null, { count: 0 });
            const salesTotal = rows.reduce((s, r) => s + (r.escrow_held || 0), 0);
            const calc = _settleCalc(salesTotal, cfg);
            const admin = _adminAccount();
            const payout = calc.payout;
            const ids = rows.map(r => r.id);
            const raw = new Date().toISOString();
            const month = opts.month || rows[0].settle_month || _kstMonth();
            db.get(`SELECT realname, bank, account FROM users WHERE name = ?`, [seller], (ue0, u) => {
                if (ue0) return cb && cb(ue0);
                if (!u) return cb && cb(Object.assign(new Error('정산 대상 상점 계정을 찾을 수 없습니다.'), { code: 'NO_USER' }));
                const bank = (u.bank || '').trim(), account = (u.account || '').trim(), holder = (u.realname || seller);
                // 🏦 등록계좌 미등록이면 지급 보류 — 에스크로를 그대로 두고(주문 settled=0 유지) 계좌 등록 후 지급.
                //   단, 'wallet'(앱 지갑 자동적립) 방식은 외부 계좌가 필요 없으므로 계좌 미등록이어도 지급 가능.
                if (BANK_PROVIDER !== 'wallet' && (!bank || !account)) return cb && cb(Object.assign(new Error('정산 대상 상점의 출금 계좌(은행/계좌번호)가 등록되지 않아 지급을 보류했습니다.'), { code: 'ACCOUNT_MISSING' }));
                const now = new Date().toLocaleString('ko-KR');
                const itemsJson = JSON.stringify(rows.map(r => ({ orderId: r.id, name: r.productName || r.id, buyer: r.buyer, amount: r.escrow_held || 0 })));
                _tx(() => {
                    db.run('BEGIN IMMEDIATE');
                    // 이중 정산 차단: settled=0 조건부 플립을 먼저 수행(이미 정산됐으면 this.changes===0 → 롤백).
                    db.run(`UPDATE product_orders SET settled = 1, settled_at = ? WHERE settled = 0 AND id IN (${ids.map(() => '?').join(',')})`, [raw, ...ids], function (fe) {
                        if (fe) { db.run('ROLLBACK'); return cb && cb(fe); }
                        if (this.changes === 0) { db.run('ROLLBACK'); return cb && cb(null, { count: 0, already: true }); }
                        // 에스크로(Admin 보관)에서 지급액 차감 — 등록계좌로 직접 지급(인앱 잔액 적립 없음).
                        db.run(`UPDATE users SET balance = balance - ? WHERE name = ? AND balance >= ?`, [payout, admin, payout], function (de) {
                            if (de) { db.run('ROLLBACK'); return cb && cb(de); }
                            if (this.changes === 0) { db.run('ROLLBACK'); return cb && cb(Object.assign(new Error('Admin 보관(에스크로) 잔액이 부족합니다.'), { code: 'ESCROW_SHORT' })); }
                            // 💰 'wallet'(앱 지갑 자동적립): 에스크로에서 차감한 지급액을 판매자 앱 지갑(balance)으로 즉시 적립 → 외부 은행 불필요.
                            if (BANK_PROVIDER === 'wallet') { db.run(`UPDATE users SET balance = balance + ? WHERE name = ?`, [payout, seller]); }
                            // 🏦 이체 상태 초기값: mock/wallet은 즉시 완료(paid), 실 공급자는 'requested'(커밋 후 이체 시도).
                            const initStatus = (BANK_PROVIDER === 'mock' || BANK_PROVIDER === 'wallet') ? 'paid' : 'requested';
                            db.run(`INSERT INTO payouts (seller, amount, bank, account, accountHolder, salesTotal, payFee, month, items, orderIds, status, provider, auto, date, rawDate, paid_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
                                [seller, payout, bank, account, holder, salesTotal, calc.payFee, month, itemsJson, JSON.stringify(ids), initStatus, BANK_PROVIDER, opts.auto ? 1 : 0, now, raw, (initStatus === 'paid' ? raw : null)], function (ie) {
                                    if (ie) { db.run('ROLLBACK'); return cb && cb(ie); }
                                    const payoutId = this.lastID;
                                    db.run('COMMIT', async () => {
                                        try { console.log(`[정산 지급${opts.auto ? '(자동)' : ''}] ${seller} ${payout.toLocaleString()}원 → ${bank} ${account} (provider=${BANK_PROVIDER})`); } catch (_) {}
                                        const base = { count: rows.length, salesTotal, payFee: calc.payFee, payout, bank, account, holder, payoutId };
                                        if (BANK_PROVIDER === 'mock' || BANK_PROVIDER === 'wallet') return cb && cb(null, Object.assign(base, { status: 'paid' }));
                                        // 🏦 실 계좌이체 시도(에스크로는 이미 차감됨 — 실패 시 status=failed로 두고 재시도 경로 제공, 재차감 없음).
                                        try {
                                            const tr = await _bankTransfer({ bank, account, holder, amount: payout, memo: 'Alpha K 정산 ' + month, payoutId });
                                            const st = tr.ok ? 'paid' : 'failed';
                                            const fc = tr.ok ? null : (tr.code || 'UNKNOWN');
                                            db.run(`UPDATE payouts SET status=?, transfer_ref=?, fail_reason=?, fail_code=?, paid_at=? WHERE id=?`, [st, tr.ref || null, tr.ok ? null : (tr.error || '이체 실패'), fc, tr.ok ? new Date().toISOString() : null, payoutId]);
                                            if (!tr.ok) { try { console.warn(`[정산 이체실패] payout#${payoutId} ${seller} ${payout.toLocaleString()}원 · ${fc} · ${tr.error}`); } catch (_) {} }
                                            cb && cb(null, Object.assign(base, { status: st, transferRef: tr.ref || null, transferError: tr.ok ? null : tr.error, failCode: fc }));
                                        } catch (ex) {
                                            const msg = String((ex && ex.message) || ex).slice(0, 200);
                                            db.run(`UPDATE payouts SET status='failed', fail_reason=?, fail_code='UNKNOWN' WHERE id=?`, [msg, payoutId]);
                                            cb && cb(null, Object.assign(base, { status: 'failed', transferError: msg }));
                                        }
                                    });
                                });
                        });
                    });
                });
            });
        });
    });
}
// 💰 Admin: 정산 실행(수동) — 등록계좌 직접 지급 방식. 자금은 에스크로→지급(인앱 잔액 미적립).
app.post('/api/tax/settle', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const seller = String(req.body.seller || '').trim();
    const month = String(req.body.month || '').slice(0, 7);
    if (!seller) return res.status(400).json({ error: '정산 대상 상점(seller)이 없습니다.' });
    _executeSettlement(seller, { month: month || null, auto: false }, (e, r) => {
        if (e) return res.status(e.code === 'ACCOUNT_MISSING' ? 409 : 400).json({ error: e.message, code: e.code || null });
        if (!r || !r.count) return res.status(400).json({ error: '정산할 구매확정 주문이 없습니다.' });
        res.json({ success: true, seller, count: r.count, salesTotal: r.salesTotal, payFee: r.payFee, payout: r.payout, adminRevenue: r.payFee, bank: r.bank, account: r.account });
    });
});
// Admin: 발행 이력 전체(월/업체 필터)
app.get('/api/admin/tax/invoices', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const month = String(req.query.month || '').slice(0, 7);
    let where = '1=1'; const params = [];
    if (month) { where += ` AND batchMonth=?`; params.push(month); }
    db.all(`SELECT * FROM tax_invoices WHERE ${where} ORDER BY id DESC LIMIT 500`, params, (err, rows) => {
        if (err) return res.status(500).json({ error: err.message });
        res.json((rows || []).map(r => { let p = {}; try { p = JSON.parse(r.payload || '{}'); } catch(_){} return Object.assign({}, r, { payloadObj: p }); }));
    });
});
// 세금계산서 1건 발행(Admin이 특정 업체 커미션 세금계산서 발행). transactionId 없음(월 정산 커미션).
async function _issueOne(body){
    const b = body || {};
    const seller = String(b.seller || '').trim();            // 공급받는자(업체)
    const supplier = b.supplier || {};                        // 공급자(플랫폼/Admin)
    const recipient = b.recipient || { name: seller };        // 공급받는자(업체)
    // 🧾 품목(최대 16). items 배열이 오면 그대로, 없으면 단일 item(하위호환)으로 구성.
    const _mkItem = (it) => { it = it || {}; const s = _n(it.supplyAmount), t = _n(it.taxAmount); let tot = _n(it.totalAmount); if (!tot) tot = s + t;
        return { month: String(it.month||''), day: String(it.day||''), name:String(it.name||''), spec:String(it.spec||''), qty:(it.qty===''||it.qty==null)?'':Number(it.qty), unitPrice:_n(it.unitPrice), supplyAmount:s, taxAmount:t, totalAmount:tot, remark:String(it.remark||'') }; };
    let items = (Array.isArray(b.items) && b.items.length) ? b.items.map(_mkItem).filter(x => x.name || x.supplyAmount || x.totalAmount) : null;
    if (!items || !items.length) { const item = b.item || {}; items = [_mkItem({ name: item.name || '플랫폼 이용 수수료', spec:item.spec, qty:item.qty||1, supplyAmount: (b.supplyAmount!=null?b.supplyAmount:item.supplyAmount), taxAmount: (b.taxAmount!=null?b.taxAmount:item.taxAmount), totalAmount: (b.totalAmount!=null?b.totalAmount:item.totalAmount), remark:item.remark })]; }
    if (items.length > 16) items = items.slice(0, 16);
    // 합계: 명시 총액이 오면 사용, 아니면 품목 합.
    let supplyAmount = (b.supplyAmount != null) ? _n(b.supplyAmount) : items.reduce((s, it) => s + it.supplyAmount, 0);
    let taxAmount = (b.taxAmount != null) ? _n(b.taxAmount) : items.reduce((s, it) => s + it.taxAmount, 0);
    let totalAmount = (b.totalAmount != null) ? _n(b.totalAmount) : items.reduce((s, it) => s + it.totalAmount, 0);
    if (!totalAmount) totalAmount = supplyAmount + taxAmount;
    if (!supplier.name || !_digits(supplier.bizNo)) throw new Error('공급자(플랫폼) 상호·사업자번호를 입력하세요.');
    if (totalAmount <= 0) throw new Error('발행 금액이 0원입니다.');
    const pay = b.payment || {};
    const payload = {
        documentType: (b.docType === 'invoice') ? 'invoice' : 'tax_invoice',   // 세금계산서 | 계산서(면세)
        issueType: b.issueType || 'normal',                 // 일반|영세율|위수탁|위수탁영세율
        recipientIdType: b.recipientIdType || 'biz',         // 공급받는자구분: biz|resident|foreign
        purposeType: b.purposeType || 'receipt',             // 영수(receipt) | 청구(claim)
        taxType: b.taxType || 'taxable',
        writeDate: b.writeDate || new Date().toISOString().slice(0, 10), supplyDate: b.supplyDate || null, sendToNts: true,
        seller, buyer: b.buyer || '', batchMonth: b.batchMonth || null,
        supplier: { bizNo:_digits(supplier.bizNo), subBizNo:String(supplier.subBizNo||''), name:String(supplier.name||''), ceoName:String(supplier.ceoName||''), address:String(supplier.address||''), bizType:String(supplier.bizType||''), bizClass:String(supplier.bizClass||''), email:String(supplier.email||''), phone:String(supplier.phone||'') },
        recipient: { bizNo:_digits(recipient.bizNo), subBizNo:String(recipient.subBizNo||''), name:String(recipient.name||seller), ceoName:String(recipient.ceoName||''), address:String(recipient.address||''), bizType:String(recipient.bizType||''), bizClass:String(recipient.bizClass||''), email:String(recipient.email||''), email2:String(recipient.email2||''), phone:String(recipient.phone||'') },
        items,
        payment: { cash:_n(pay.cash), check:_n(pay.check), note:_n(pay.note), credit:_n(pay.credit) },   // 현금·수표·어음·외상미수금
        amounts: { supplyAmount, taxAmount, totalAmount }, memo: String(b.memo || '')
    };
    // 발급보류(draft): 팍스빌 전송 없이 '작성중'으로 저장. 아니면 실제 발급.
    const pax = b.draft ? { mock: true, invoiceNo: 'DRAFT-' + Date.now(), issueStatus: 'draft', ntsStatus: 'not_sent' } : await _postToPaxbill('issue', payload);
    const now = _taxNow();
    const invoiceNo = pax.invoiceNo || ('TAX-' + Date.now());
    const issueStatus = pax.issueStatus || 'issued';
    const ntsStatus = pax.ntsStatus || (pax.mock ? 'nts_sent_mock' : 'nts_requested');
    const id = await new Promise((resolve, reject) => {
        db.run(`INSERT INTO tax_invoices (transactionId, seller, buyer, invoiceNo, issueStatus, ntsStatus, supplierBizNo, supplierName, recipientBizNo, recipientName, supplyAmount, taxAmount, totalAmount, invoiceType, batchMonth, payload, paxbillResponse, created_at, updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
            [b.transactionId || null, seller, b.buyer || '', invoiceNo, issueStatus, ntsStatus, payload.supplier.bizNo, payload.supplier.name, payload.recipient.bizNo, payload.recipient.name, supplyAmount, taxAmount, totalAmount, b.invoiceType || 'commission', b.batchMonth || null, JSON.stringify(payload), JSON.stringify(pax), now, now],
            function(err){ if (err) reject(err); else resolve(this.lastID); });
    });
    return { id, invoiceNo, issueStatus, ntsStatus, seller, supplyAmount, taxAmount, totalAmount, paxbill: pax };
}
app.post('/api/tax/issue', async (req, res) => {
    if (!requireAdmin(req, res)) return;
    try { const out = await _issueOne(req.body); res.json(Object.assign({ success: true }, out)); }
    catch(e) { res.status(500).json({ error: (e && e.message) || '발행 실패' }); }
});
// Admin: 월 일괄 발행 — vendors:[{seller, recipient?, supplyAmount, taxAmount, totalAmount, item?}]
app.post('/api/tax/issue-bulk', async (req, res) => {
    if (!requireAdmin(req, res)) return;
    const b = req.body || {};
    const vendors = Array.isArray(b.vendors) ? b.vendors : [];
    const supplier = b.supplier || {};
    if (!supplier.name || !_digits(supplier.bizNo)) return res.status(400).json({ error: '공급자(플랫폼) 상호·사업자번호를 입력하세요.' });
    if (!vendors.length) return res.status(400).json({ error: '발행 대상 업체가 없습니다.' });
    const results = [];
    for (const v of vendors) {
        try {
            const out = await _issueOne({ seller: v.seller, buyer: v.seller, supplier, recipient: v.recipient || { name: v.seller }, item: v.item || { name: (b.batchMonth || '') + ' 플랫폼 이용 수수료' }, supplyAmount: v.supplyAmount, taxAmount: v.taxAmount, totalAmount: v.totalAmount, writeDate: b.writeDate, batchMonth: b.batchMonth, invoiceType: 'commission', memo: b.memo });
            results.push({ seller: v.seller, ok: true, invoiceNo: out.invoiceNo, id: out.id });
        } catch(e) { results.push({ seller: v.seller, ok: false, error: (e && e.message) || '실패' }); }
    }
    res.json({ success: true, count: results.filter(r => r.ok).length, total: results.length, results });
});
// 세금계산서 삭제(매출 취소 등). live 발행분은 국세청 취소가 별도 필요하므로 기록만 삭제.
app.delete('/api/tax/invoices/:id', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const id = Number(req.params.id);
    db.run(`DELETE FROM tax_invoices WHERE id = ?`, [id], function(err) {
        if (err) return res.status(500).json({ error: err.message });
        res.json({ success: true, deleted: this.changes });
    });
});
// 여러 건 삭제
app.post('/api/tax/invoices/delete-many', (req, res) => {
    if (!requireAdmin(req, res)) return;
    const ids = (Array.isArray(req.body.ids) ? req.body.ids : []).map(Number).filter(Boolean);
    if (!ids.length) return res.status(400).json({ error: '삭제할 항목이 없습니다.' });
    db.run(`DELETE FROM tax_invoices WHERE id IN (${ids.map(() => '?').join(',')})`, ids, function(err) {
        if (err) return res.status(500).json({ error: err.message });
        res.json({ success: true, deleted: this.changes });
    });
});
// 상태 새로고침(국세청 전송 결과 조회 — live 시)
app.post('/api/tax/invoices/:id/refresh', async (req, res) => {
    if (!requireAdmin(req, res)) return;
    const id = Number(req.params.id);
    db.get(`SELECT * FROM tax_invoices WHERE id = ?`, [id], async (err, row) => {
        if (err) return res.status(500).json({ error: err.message });
        if (!row) return res.status(404).json({ error: '전자세금계산서를 찾을 수 없습니다.' });
        try {
            let payload = {}; try { payload = JSON.parse(row.payload || '{}'); } catch(_){}
            const pax = await _postToPaxbill('status', { id: row.id, invoiceNo: row.invoiceNo, payload });
            const now = _taxNow();
            db.run(`UPDATE tax_invoices SET issueStatus=?, ntsStatus=?, paxbillResponse=?, updated_at=? WHERE id=?`,
                [pax.issueStatus || row.issueStatus, pax.ntsStatus || row.ntsStatus, JSON.stringify(pax), now, id],
                (e2) => e2 ? res.status(500).json({ error: e2.message }) : res.json({ success: true, id, issueStatus: pax.issueStatus || row.issueStatus, ntsStatus: pax.ntsStatus || row.ntsStatus }));
        } catch(e) { res.status(500).json({ error: (e && e.message) || '상태 조회 실패' }); }
    });
});

// 🔐 방 참가자 도출 — 개인 룸 대상 전송용. 주문방(room_ord_)은 id로 파싱 불가 → chat_rooms 캐시(ORDER_ROOMS)에서 해석.
function _roomParticipants(roomId) {
    const id = String(roomId || '');
    if (id.startsWith('room_ord_')) { const m = ORDER_ROOMS.get(id); return m ? [m.buyer, m.seller].filter(Boolean) : []; }
    return id.replace('room_msg_', '').split('_').filter(Boolean);
}
// 두 참가자의 개인 룸에만 이벤트 전송(예전 io.emit 전체 브로드캐스트 → 무관한 사용자에게까지 채팅 노출되던 문제 제거). 크로스룸 알림은 개인 룸으로 유지.
// 🟢 온라인 사용자 추적(name → 접속 소켓 수)
const ONLINE = new Map();
const APP_ONLINE = new Map();   // 🔔 사용자별 '앱(설치형) 소켓' 접속 수 — >0이면 앱이 네이티브 알림을 띄우므로 웹푸시 생략
function _emitToRoomUsers(roomId, event, payload) {
    const parts = _roomParticipants(roomId);
    if (parts.length) { let e = io; parts.forEach(u => { e = e.to('user:' + u); }); e.emit(event, payload); }
    else io.to(roomId).emit(event, payload);   // 비표준 roomId 폴백
}
io.on('connection', (socket) => {
    // 🔐 소켓 신원 바인딩 — 핸드셰이크 토큰으로 사용자 판정(발신자 위조 차단) + 개인 룸 자동 가입(스코프 전송 수신용)
    try {
        const t = socket.handshake && socket.handshake.auth && socket.handshake.auth.token;
        const s = t && SESSIONS.get(String(t));
        socket.data.user = s ? s.name : null;
        socket.data.isApp = !!(socket.handshake && socket.handshake.auth && (socket.handshake.auth.isApp === true || socket.handshake.auth.isApp === 1 || socket.handshake.auth.isApp === '1'));
        if (socket.data.user) socket.join('user:' + socket.data.user);
    } catch (_) { socket.data.user = null; }
    // 🟢 접속 상태(presence) — 사용자별 소켓 수 카운트. 0→1이면 온라인, 1→0이면 오프라인 브로드캐스트.
    try {
        const u = socket.data.user;
        if (u) {
            const n = (ONLINE.get(u) || 0) + 1; ONLINE.set(u, n);
            if (n === 1) io.emit('presence', { user: u, online: true });
            if (socket.data.isApp) APP_ONLINE.set(u, (APP_ONLINE.get(u) || 0) + 1);   // 📱 앱 소켓 카운트
        }
    } catch (_) {}
    socket.on('disconnect', () => {
        try {
            const u = socket.data.user; if (!u) return;
            if (socket.data.isApp) { const a = (APP_ONLINE.get(u) || 1) - 1; if (a <= 0) APP_ONLINE.delete(u); else APP_ONLINE.set(u, a); }
            const n = (ONLINE.get(u) || 1) - 1;
            if (n <= 0) { ONLINE.delete(u); io.emit('presence', { user: u, online: false }); }
            else ONLINE.set(u, n);
        } catch (_) {}
    });
    socket.on('join_room', (roomId) => { socket.join(roomId); });
    // 💬 읽음 처리(카톡식 '1' 제거) — 방 진입/수신 시 호출. 내 lastReadId 갱신 + 상대에게 통지 + 상대의 lastRead 회신.
    socket.on('read_room', (d) => {
        const me = socket.data.user; if (!me || !d || !d.roomId) return;
        const roomId = String(d.roomId);
        db.get(`SELECT MAX(id) mx FROM chats WHERE roomId = ?`, [roomId], (e, r) => {
            const mx = (r && r.mx) || 0;
            db.run(`INSERT INTO chat_reads (roomId, userName, lastReadId) VALUES (?, ?, ?) ON CONFLICT(roomId, userName) DO UPDATE SET lastReadId = MAX(lastReadId, excluded.lastReadId)`, [roomId, me, mx], () => {
                const others = _roomParticipants(roomId).filter(u => u && u !== me);
                others.forEach(o => {
                    try { io.to('user:' + o).emit('room_read', { roomId, reader: me, lastReadId: mx }); } catch (_) {}   // 상대 화면의 내 '1' 제거용
                    db.get(`SELECT lastReadId FROM chat_reads WHERE roomId = ? AND userName = ?`, [roomId, o], (e2, rr) => {   // 내가 볼 상대 읽음 상태 회신
                        try { io.to('user:' + me).emit('room_read', { roomId, reader: o, lastReadId: (rr && rr.lastReadId) || 0 }); } catch (_) {}
                    });
                });
            });
        });
    });
    // 🖥 원격제어 신호 중계 — 화면 프레임/입력 이벤트를 상대(수신자 개인 룸)에게만 전달.
    //    d = { to:'상대이름', roomId, kind:'frame'|'input'|'ctrl', ... }. 발신자는 토큰 신원으로 강제.
    socket.on('rc_signal', (d) => {
        if (!d || !d.to || !socket.data.user) return;
        io.to('user:' + String(d.to)).emit('rc_signal', Object.assign({}, d, { from: socket.data.user }));
    });
    socket.on('send_message', (data) => {
        if (!data || !data.roomId) return;
        if (!socket.data.user) return;   // 🔐 미인증 소켓 거부(발신자 위조 차단 — 본문 sender로 폴백하지 않음)
        // 발신자는 항상 토큰 신원으로 강제. '__system__'은 시스템 메시지(주문 카드 등)로만 허용.
        const isSystem = data.sender === '__system__';
        const sender = isSystem ? '__system__' : socket.data.user;
        const users = _roomParticipants(data.roomId);
        // senderPic(base64)은 DB 미저장(히스토리 경량화). 실시간엔 실어 보냄. 참가자 개인 룸에만 전송.
        db.run(`INSERT INTO chats (roomId, sender, senderPic, message, date, created_at) VALUES (?, ?, ?, ?, ?, ?)`, [data.roomId, sender, null, data.message, new Date().toLocaleString('ko-KR'), new Date().toISOString()], function() {
            const msgId = this.lastID;
            // 🗑 퇴장(숨김)한 참가자에겐 전달·푸시·친구재등록 안 함 → '나간 방은 완전히 끊김'(유령 미읽음 방지)
            db.all(`SELECT user FROM chat_hidden WHERE roomId = ?`, [data.roomId], (eh, hrows) => {
                const hidden = new Set((hrows || []).map(r => r.user));
                if (users.length === 2 && !hidden.has(users[0]) && !hidden.has(users[1])) {
                    db.run(`INSERT OR IGNORE INTO friends (userName, friendName) VALUES (?, ?)`, [users[0], users[1]]);
                    db.run(`INSERT OR IGNORE INTO friends (userName, friendName) VALUES (?, ?)`, [users[1], users[0]]);
                }
                const payload = Object.assign({}, data, { sender, id: msgId });
                if (users.length) users.forEach(u => { if (u && !(u !== sender && hidden.has(u))) { try { io.to('user:' + u).emit('receive_message', payload); } catch (_) {} } });
                else { try { io.to(data.roomId).emit('receive_message', payload); } catch (_) {} }
                try {
                    const preview = _pushPreview(String(data.message || ''));
                    if (preview && sender !== '__system__') users.forEach(u => { if (u && u !== sender && !hidden.has(u)) sendPushToUser(u, { title: sender, body: preview, data: { roomId: data.roomId } }); });
                } catch (_) {}
            });
        });
    });
    // 메시지 수정 (작성자만 — 인증 소켓이면 토큰 신원으로 판정)
    socket.on('edit_message', (data) => {
        if (!data || !data.id) return;
        if (!socket.data.user) return;   // 🔐 미인증 소켓 거부(본문 sender 폴백 금지)
        const sender = socket.data.user;
        db.run(`UPDATE chats SET message = ? WHERE id = ? AND sender = ?`, [data.message, data.id, sender], function() {
            if (this.changes) _emitToRoomUsers(data.roomId, 'message_edited', { id: data.id, roomId: data.roomId, message: data.message, sender });
        });
    });
    // 메시지 삭제 (작성자만)
    socket.on('delete_message', (data) => {
        if (!data || !data.id) return;
        if (!socket.data.user) return;   // 🔐 미인증 소켓 거부(본문 sender 폴백 금지)
        const sender = socket.data.user;
        db.run(`DELETE FROM chats WHERE id = ? AND sender = ?`, [data.id, sender], function() {
            if (this.changes) _emitToRoomUsers(data.roomId, 'message_deleted', { id: data.id, roomId: data.roomId, sender });
        });
    });
});

server.listen(PORT, '0.0.0.0', () => { console.log(`[EARTH MASTER VER] BOUND ON PORT ${PORT}`); });