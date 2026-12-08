# Co-Text 클라이언트

from socket import *
from threading import Thread, Event, Lock
from collections import deque
import os
import stat
import shutil
import subprocess
import sys

HOST = '127.0.0.1'
PORT = 5000
BUFSIZE = 1024
SEP = ':'           # 필드 구분 문자 (메소드:필드1:...:필드n\n)
ENC = 'utf-8'
BAD_CHARS = set('\\/:*?"<>|')   # 이름에 쓸 수 없는 문자

stop_event = Event()
CLEAR_INPUT_LINE = '\x1b[1A\x1b[2K'   # 커서를 한 줄 위로 올려 그 줄을 지우는 ANSI 코드
state_lock = Lock()      # 메인 스레드와 수신 스레드가 함께 쓰는 상태 보호
state = {
    'id': None,          # 내 ID
    'room': None,        # 현재 방
    'easy': False,       # 해설 모드
}
# 응답 대기 중인 요청 (메소드, 정보). 응답은 요청 순서대로 오므로 앞에서부터 꺼내 짝을 맞춘다
pending = deque()
drafts = {}              # {문서: 방}  작업본이 어느 방의 문서인지

HELP = """명령어
  /rooms               방 목록 보기
  /create 방제목        새 방 만들기 (만든 사람은 바로 입장)
  /join 방제목          방 입장 (방의 문서를 받음)
  /leave               방 나가기
  /delroom 방제목       현재 방 삭제 (문서도 함께 삭제)
  /newdoc 문서제목      현재 방의 문서 만들기 (방마다 1개, 예: 회의록.txt)
  /doc                 현재 방의 문서 보기
  /edit                작업본(work)을 메모장으로 열기 (작업본이 없으면 최신본을 복사해서 시작)
  /submit              저장한 작업본을 서버에 제출 -> 같은 방에 배포
  /view                최신본(latest)을 메모장으로 열기 (작업본과 비교용)
  /rename 새제목        문서 이름 바꾸기
  /w 상대ID 메시지      귓속말
  /easy                해설 모드 켜기/끄기
  /help                도움말
  /quit, Ctrl+C        종료
  그냥 입력             같은 방에 채팅 전송"""

BASE = os.path.dirname(os.path.abspath(__file__))              # client 폴더
WORK_DIR = os.path.join(BASE, 'work')


# 요청 전송: 메소드:필드1:필드2\n + 본문
def send(sock, *fields, body=b''):
    sock.sendall((SEP.join(fields) + '\n').encode(ENC) + body)


# 요청을 pending에 기록한 뒤 전송 (로그인 이후의 모든 요청)
def request(sock, *fields, body=b'', **info):
    if fields[0] == 'EDIT':
        info.update(room=fields[2], doc=fields[3], body=body)   # 성공하면 latest에 저장할 내용
    with state_lock:
        pending.append((fields[0], info))
    send(sock, *fields, body=body)


# ---------------- 파일 ----------------
# ID, 방 제목, 문서 제목으로 쓸 수 있는 이름인지 (보내기 전 입력 검사, 받은 이름 검사)
def valid_name(name):
    return (0 < len(name) <= 50 and name == name.strip() and not name.endswith(('.', '.part'))
            and name.isprintable() and not (set(name) & BAD_CHARS))


# client/latest/<방> (없으면 만든다)
def latest_dir(room):
    path = os.path.join(BASE, 'latest', room)
    os.makedirs(path, exist_ok=True)
    return path


# client/latest/<방>/<문서>
def latest_path(room, doc):
    return os.path.join(latest_dir(room), doc)


# client/work/<문서> (없으면 폴더를 만든다)
def work_path(doc):
    os.makedirs(WORK_DIR, exist_ok=True)
    return os.path.join(WORK_DIR, doc)


# 읽기 전용 파일을 쓰기 가능으로 바꾼다
def make_writable(path):
    if os.path.exists(path):
        os.chmod(path, stat.S_IREAD | stat.S_IWRITE)


# latest/<방>에서 keep 이외의 파일 삭제 (방마다 문서 1개)
def clear_latest(room, keep=None):
    folder = latest_dir(room)
    for name in os.listdir(folder):
        path = os.path.join(folder, name)
        if name != keep and os.path.isfile(path):
            make_writable(path)
            os.remove(path)


# 받은 문서를 latest에 저장 (.part 임시 파일에 다 쓴 뒤 교체)
def save_latest(room, doc, body):
    path = latest_path(room, doc)
    with open(path + '.part', 'wb') as f:
        f.write(body)
    make_writable(path)
    os.replace(path + '.part', path)
    clear_latest(room, keep=doc)


# 메모장으로 열기 (Popen이라 기다리지 않고 채팅을 계속할 수 있다)
def open_notepad(path):
    if os.name == 'nt':
        subprocess.Popen(['notepad.exe', path])
    else:
        print(f'(메모장 자동 실행은 Windows에서만 동작합니다) 파일 위치: {path}')


# 문서 내용을 테두리와 함께 출력
def print_doc(doc, body):
    text = body.decode(ENC, errors='replace')
    print(f'┌──── {doc} ────')
    print(text if text.strip() else '(빈 문서)')
    print('└' + '─' * 20)


# 편집 중에 새 최신본이 오면 작업본은 그대로라고 안내 (문서 동시 수정)
def warn_draft(room, doc):
    if drafts.get(doc) == room and os.path.exists(work_path(doc)):
        print('※ 편집 중인 작업본은 그대로 두었습니다. /view 로 최신본을, /edit 로 작업본을 열어 비교하세요.')


# 제출에 성공한 작업본 삭제 (제출 후 더 고쳤다면 남겨 둔다)
def clear_draft(room, doc, body):
    work = work_path(doc)
    try:
        with open(work, 'rb') as f:
            if f.read() != body:
                return
        os.remove(work)
    except OSError:
        return
    if drafts.get(doc) == room:
        drafts.pop(doc)


# ---------------- 실패 응답 해석 ----------------
METHOD_NAMES = {
    'REG': '회원가입', 'LOG': '로그인', 'ROOMS': '방 목록 조회', 'NEWROOM': '방 생성', 'JOIN': '방 입장',
    'LEAVE': '방 퇴장', 'DELROOM': '방 삭제', 'NEWDOC': '문서 생성', 'EDIT': '문서 제출',
    'RENAME': '문서 이름 변경','SEND': '메시지 전송', 'WHISPER': '귓속말', 'EASY': '해설 모드 설정',
}

FAIL_REASONS = {     # FAIL 문구 -> 오류 설명
    'Incorrect Format': '요청 형식이 올바르지 않습니다.',
    'Empty Client': '클라이언트 ID가 비어 있습니다.',
    'Existing Client': '이미 있는 ID입니다. 다른 ID를 입력하세요.',
    'Already Logged In': '이미 로그인 중인 ID입니다.',
    'Unregistered Client': '서버에 등록되지 않은 ID입니다. 먼저 회원가입하세요.',
    'Not Found Client': '현재 방에 참여하고 있지 않습니다.',
    'Empty Room Name': '방 제목이 비어 있습니다.',
    'Existing Room Name': '같은 제목의 방이 이미 있습니다. /join 방제목 으로 입장하세요.',
    'Not Found Room Name': '존재하지 않는 방입니다. /rooms 로 방 목록을 확인하세요.',
    'Existing Document': '이 방에는 이미 문서가 있습니다. (방마다 문서 1개) /edit 으로 편집하세요.',
    'Empty Document Name': '문서 제목이 비어 있습니다.',
    'Not Found Document Name': '서버에 없는 문서입니다. 삭제되었거나 이름이 바뀌었습니다.',
    'Empty New Document Name': '새로운 문서 제목이 비어 있습니다.',
    'Empty Size': '문서 크기가 비어 있습니다.',
    'Empty Message': '보낼 메시지가 비어 있습니다.',
    'Empty To Client': '귓속말을 받을 ID가 비어 있습니다.',
    'Not Found To Client': '상대가 같은 방에 없습니다.',
    'Empty Mode': '해설 모드 값이 비어 있습니다.',
    'Incorrect Mode': '해설 모드는 ON 또는 OFF만 가능합니다.',
}


# FAIL 문구를 오류 문장으로 바꾼다
def describe_fail(method, phrase):
    name = METHOD_NAMES.get(method, '요청')
    return f'[오류] {name} 실패: ' + FAIL_REASONS.get(phrase, f'알 수 없는 오류 ({phrase})')


# ---------------- 수신 스레드 ----------------
# 받은 한 줄 처리: SUCCESS/FAIL은 응답(pending에서 꺼내 짝 맞춤), 그 밖은 push
# 본문이 이어지면 (본문 크기, 본문을 다 받은 뒤 부를 함수)를 반환
def on_line(text):
    code = text.split(SEP, 1)[0]
    if code in ('SUCCESS', 'FAIL'):
        with state_lock:
            method, info = pending.popleft() if pending else ('', {})
        if code == 'FAIL':
            on_fail(method, info, text.partition(SEP)[2])
            return None
        return on_success(method, info, text.split(SEP)[1:])

    if code == 'UPDATE':                               # UPDATE:[cid]:[room]:[doc]:[size]\n + 본문
        _, cid, room, doc, size = text.split(SEP, 4)
        check_names(room, doc)
        return int(size), lambda body: on_update(cid, room, doc, body)

    # 마지막 필드(message, description) 안의 ':'는 나누지 않는다
    if code == 'MSG':                                  # MSG:[cid]:[room]:[message]
        _, cid, room, message = text.split(SEP, 3)
        print(f'[{room}] {cid}: {message}')
    elif code == 'WHISPER':                            # WHISPER:[cid]:[room]:[to_cid]:[message]
        _, cid, room, _, message = text.split(SEP, 4)
        print(f'(귓속말) {cid}: {message}')
    elif code == 'EXPLAIN':                            # EXPLAIN:[term]:[description]
        _, term, desc = text.split(SEP, 2)
        print(f'    └ {term}: {desc}')
    elif text:
        print(text)
    return None


# 서버에서 받은 이름이 안전한지 검사 (엉뚱한 경로에 파일이 생기지 않게)
def check_names(*names):
    for name in names:
        if not valid_name(name):
            raise ValueError('잘못된 이름: ' + name)


# 성공 응답 처리. JOIN(문서 있음)과 NEWDOC은 본문이 이어지므로 (크기, 함수)를 반환
def on_success(method, info, fields):
    room, doc = info.get('room'), info.get('doc')

    if method == 'ROOMS':
        print('방 목록:', ', '.join(fields[1:]) or '(없음)')

    elif method == 'NEWROOM':
        with state_lock:
            state['room'] = room
        clear_latest(room)
        print(f'방 [{room}]을 만들고 입장했습니다. /newdoc 문서제목 으로 문서를 만들어 보세요.')

    elif method == 'JOIN':
        if len(fields) == 3:                           # 문서 있음: 본문이 이어진다
            check_names(fields[1])
            return int(fields[2]), lambda body: on_joined(room, fields[1], body)
        with state_lock:                               # 문서 없음
            state['room'] = room
        clear_latest(room)
        print(f'방 [{room}]에 입장했습니다. 아직 문서가 없습니다. /newdoc 문서제목 으로 만들어 보세요.')

    elif method in ('LEAVE', 'DELROOM'):
        with state_lock:
            if state['room'] == room:
                state['room'] = None
        print(f'방 [{room}]에서 나왔습니다.' if method == 'LEAVE' else f'방 [{room}]을 삭제했습니다.')

    elif method == 'NEWDOC':
        return int(fields[1]), lambda body: on_new_doc(room, doc, body)

    elif method == 'EDIT':
        body = info['body']
        save_latest(room, doc, body)                   # 제출한 내용이 최신본
        clear_draft(room, doc, body)
        print(f'{doc} 수정본을 제출했습니다. 같은 방 참가자에게 배포됩니다.')
        print_doc(doc, body)

    elif method == 'RENAME':
        new = info['new']
        os.replace(latest_path(room, doc), latest_path(room, new))
        print(f'문서 이름을 {doc}에서 {new}(으)로 바꿨습니다.')

    elif method == 'SEND':
        print(f"[{room}] {state['id']}: {info['message']}")

    elif method == 'WHISPER':
        print(f"(발신) {info['to']}: {info['message']}")

    elif method == 'EASY':
        with state_lock:
            state['easy'] = info['mode'] == 'ON'
        print('해설 모드 켜짐: 상대방 채팅의 전공 용어를 풀이합니다.' if state['easy'] else '해설 모드 꺼짐')
    return None


# 실패 응답 처리. 방/문서 삭제를 알리는 push가 없으므로 Not Found 실패로 알게 되면 상태를 정리한다
def on_fail(method, info, phrase):
    print(describe_fail(method, phrase))
    room = info.get('room')
    if method == 'EDIT':
        print('    작업본(work)은 그대로 남아 있습니다.')
    elif method == 'SEND':
        print(f"    보내지 못한 메시지: {info['message']}")
    if method != 'JOIN' and phrase in ('Not Found Room Name', 'Not Found Client'):
        with state_lock:
            if state['room'] == room:
                state['room'] = None
        print('    방이 삭제되었거나 방에서 나온 상태입니다. /rooms 로 방 목록을 확인하세요.')
    elif phrase == 'Not Found Document Name':
        clear_latest(room)
        print(f'    /join {room} 으로 서버의 최신 문서를 다시 받으세요.')


# 방 입장 후 문서 본문을 다 받았을 때
def on_joined(room, doc, body):
    save_latest(room, doc, body)
    with state_lock:
        state['room'] = room
    print(f'방 [{room}]에 입장했습니다.')
    print_doc(doc, body)
    warn_draft(room, doc)


# 새 문서 본문을 다 받았을 때
def on_new_doc(room, doc, body):
    save_latest(room, doc, body)
    print(f'문서 {doc}을(를) 만들었습니다. /edit 으로 편집하세요.')
    print_doc(doc, body)


# UPDATE 본문을 다 받았을 때. work는 건드리지 않아 편집 중인 내용이 보존된다
def on_update(cid, room, doc, body):
    save_latest(room, doc, body)
    print(f'\n{cid}님의 문서를 받았습니다: {doc} ({len(body)} bytes)')
    print_doc(doc, body)
    warn_draft(room, doc)


# 수신 스레드: 본문 구간이면 size 바이트를 모아 처리, 아니면 '\n'까지 한 줄씩 on_line으로
# 본문 안의 '\n'이나 ':'는 명령으로 해석하지 않는다
def listen_for_messages(sock, buf):
    size, on_body = 0, None
    try:
        while not stop_event.is_set():
            while True:
                if on_body:
                    if len(buf) < size:
                        break
                    body = bytes(buf[:size])
                    del buf[:size]
                    done, on_body = on_body, None
                    done(body)
                elif b'\n' in buf:
                    end = buf.index(b'\n')
                    text = buf[:end].decode(ENC, errors='replace').rstrip('\r')
                    del buf[:end + 1]
                    following = on_line(text)
                    if following:
                        size, on_body = following
                else:
                    break                                      # 줄이 덜 왔으면 다음 recv를 기다림
            data = sock.recv(BUFSIZE)
            if not data:
                if not stop_event.is_set():
                    print('\n서버와 연결이 끊어졌습니다. 엔터를 누르면 종료됩니다.')
                break
            buf += data
    except Exception as e:
        if not stop_event.is_set():
            print('\nrecv 에러:', e, '엔터를 누르면 종료됩니다.')
    finally:
        stop_event.set()


# ---------------- 메인 스레드 명령 ----------------
# 현재 방의 문서 이름 (latest 폴더에서 찾음, 없으면 안내 후 None)
def room_doc(room):
    docs = sorted(n for n in os.listdir(latest_dir(room)) if not n.endswith('.part'))
    if not docs:
        print('이 방에는 아직 문서가 없습니다. /newdoc 문서제목 으로 만들어 주세요.')
        return None
    return docs[0]


# /doc : 최신본 출력
def cmd_doc(room, doc):
    with open(latest_path(room, doc), 'rb') as f:
        print_doc(doc, f.read())


# /edit : 작업본을 메모장으로 연다. 작업본이 없으면 latest를 복사해서 만든다
def cmd_edit(room, doc):
    work = work_path(doc)
    if os.path.exists(work):
        if drafts.get(doc, room) != room:                 # 다른 방의 같은 이름 작업본은 건드리지 않음
            print(f'방 [{drafts[doc]}]에서 편집하던 같은 이름의 작업본이 있습니다. 그 방에서 먼저 제출하세요: {work}')
            return
        print('편집 중인 작업본을 다시 엽니다. (최신본은 /view 로 확인)')
    else:
        shutil.copyfile(latest_path(room, doc), work)
    drafts[doc] = room
    open_notepad(work)
    print('메모장에서 저장한 뒤 /submit 을 입력하면 제출됩니다.')


# /submit : 작업본을 EDIT로 제출 (결과는 수신 스레드에서 처리)
def cmd_submit(sock, myID, room, doc):
    work = work_path(doc)
    if not os.path.isfile(work) or drafts.get(doc) != room:
        print('이 방에서 편집한 작업본이 없습니다. 먼저 /edit 으로 편집하세요.')
        return
    with open(work, 'rb') as f:
        body = f.read()
    request(sock, 'EDIT', myID, room, doc, str(len(body)), body=body)


# /view : 최신본을 메모장으로 연다 (작업본과 비교용)
def cmd_view(room, doc):
    open_notepad(latest_path(room, doc))


# ---------------- 로그인 ----------------
# 로그인/회원가입 메뉴. 수신 스레드 시작 전이라 응답을 직접 recv로 받는다
def login(sock, buf):
    # 요청 하나를 보내고 응답 한 줄을 받아 성공 여부를 반환
    def ask(*fields):
        send(sock, *fields)
        while b'\n' not in buf:
            data = sock.recv(BUFSIZE)
            if not data:
                raise ConnectionError('서버와 연결이 끊어졌습니다.')
            buf.extend(data)
        end = buf.index(b'\n')
        result, _, phrase = buf[:end].decode(ENC, errors='replace').strip().partition(SEP)
        del buf[:end + 1]
        if result != 'SUCCESS':
            print(describe_fail(fields[0], phrase))
        return result == 'SUCCESS'

    while True:
        menu = input('1. 로그인  2. 회원가입 : ').strip()
        if menu not in ('1', '2'):
            continue
        myID = input('ID 입력: ').strip()
        if not valid_name(myID):
            print('ID는 50자 이하이고 비어 있거나 \\ / : * ? " < > | 문자를 포함할 수 없습니다.')
            continue
        if menu == '2':
            if not ask('REG', myID):
                continue
            print('회원가입했습니다.')
        if ask('LOG', myID):                     # 회원가입 후 바로 로그인
            return myID


# 서버 접속 → 로그인 → 수신 스레드 시작 → 명령 입력 반복
# 실행: python client.py [서버IP] [포트]  (기본값 127.0.0.1, 5000)
if __name__ == '__main__':
    if os.name == 'nt':
        os.system('')      # Windows 콘솔에서 ANSI 코드 사용
    host = sys.argv[1] if len(sys.argv) > 1 else HOST
    try:
        port = int(sys.argv[2]) if len(sys.argv) > 2 else PORT
        if not 1 <= port <= 65535:
            raise ValueError
    except ValueError:
        print('사용법: python client.py [서버IP] [포트]  (포트는 1~65535)')
        sys.exit()
    sock = socket(AF_INET, SOCK_STREAM)
    try:
        sock.connect((host, port))
    except KeyboardInterrupt:
        print('\nCtrl+C 입력: 종료합니다.')
        sys.exit()
    except Exception:
        print('연결 실패')
        sys.exit()
    print('연결 성공')

    recv_buf = bytearray()
    try:
        myID = login(sock, recv_buf)
    except (KeyboardInterrupt, EOFError):
        print('\nCtrl+C 입력: 종료합니다.')
        sock.close()
        sys.exit()
    except OSError as e:
        print(e)
        sock.close()
        sys.exit()
    state['id'] = myID
    print(f'{myID}(으)로 로그인했습니다. 문서 폴더: {BASE}')
    print(HELP)

    Thread(target=listen_for_messages, args=(sock, recv_buf), daemon=True).start()

    try:
        while not stop_event.is_set():
            msg = input()
            if stop_event.is_set():
                break
            with state_lock:
                room, easy = state['room'], state['easy']
            cmd, _, arg = msg.partition(' ')
            arg = arg.strip()

            if cmd == '/quit':
                break
            elif cmd == '/help':
                print(HELP)
            elif cmd == '/rooms':
                request(sock, 'ROOMS', myID)
            elif cmd in ('/create', '/join'):
                if not valid_name(arg):
                    print(f'형식: {cmd} 방제목  (\\ / : * ? " < > | 사용 불가)')
                    continue
                request(sock, 'NEWROOM' if cmd == '/create' else 'JOIN', myID, arg, room=arg)
            elif cmd == '/easy':
                mode = 'OFF' if easy else 'ON'
                request(sock, 'EASY', myID, mode, mode=mode)
            elif not msg.strip():
                continue
            elif room is None:
                print('먼저 /create 방제목 또는 /join 방제목 으로 방에 들어가세요. (/rooms 로 방 목록 확인)')
            elif cmd == '/leave':
                request(sock, 'LEAVE', myID, room, room=room)
            elif cmd == '/delroom':
                if arg != room:                            # 실수로 지우지 않도록 방 제목을 직접 입력
                    print(f'방과 문서가 모두 삭제됩니다. 삭제하려면 /delroom {room} 을 입력하세요.')
                    continue
                request(sock, 'DELROOM', myID, room, room=room)
            elif cmd == '/newdoc':
                if not valid_name(arg):
                    print('형식: /newdoc 문서제목  (예: /newdoc 회의록.txt)')
                    continue
                request(sock, 'NEWDOC', myID, room, arg, room=room, doc=arg)
            elif cmd in ('/doc', '/edit', '/submit', '/view', '/rename'):
                doc = room_doc(room)
                if doc is None:
                    continue
                if cmd == '/doc':
                    cmd_doc(room, doc)
                elif cmd == '/edit':
                    cmd_edit(room, doc)
                elif cmd == '/submit':
                    cmd_submit(sock, myID, room, doc)
                elif cmd == '/view':
                    cmd_view(room, doc)
                elif not valid_name(arg):                  # /rename
                    print('형식: /rename 새제목  (예: /rename 최종본.txt)')
                else:
                    request(sock, 'RENAME', myID, room, doc, arg, room=room, doc=doc, new=arg)
            elif cmd == '/w':
                to_id, _, text = arg.partition(' ')
                if not to_id or not text or SEP in to_id:
                    print('형식: /w 상대ID 메시지')
                    continue
                if sys.stdin.isatty():
                    print(CLEAR_INPUT_LINE, end='', flush=True)  # 입력 줄을 지우고 성공 응답 때 다시 출력
                request(sock, 'WHISPER', myID, room, to_id, text, room=room, to=to_id, message=text)
            elif cmd.startswith('/'):
                print('알 수 없는 명령어입니다. /help 로 확인하세요.')
            else:
                if sys.stdin.isatty():
                    print(CLEAR_INPUT_LINE, end='', flush=True)  # 입력 줄을 지우고 성공 응답 때 다시 출력
                request(sock, 'SEND', myID, room, msg, room=room, message=msg)
    except (KeyboardInterrupt, EOFError):         # Windows에서는 Ctrl+C가 EOFError로 오기도 함
        print('\nCtrl+C 입력: 종료합니다.')
    except OSError as e:
        print('송신 에러:', e)

    stop_event.set()
    sock.close()           # 연결을 닫으면 서버가 로그아웃과 방 퇴장을 처리한다
    print('종료')
