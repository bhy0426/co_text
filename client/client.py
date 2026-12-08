# Co-Text 클라이언트 (문서 공동 편집 프로토콜)
# 수업 예제(8_Client_pro_file.py)의 구조를 따른다.
#   메인 스레드: 명령 입력 -> 요청 전송
#   수신 스레드: listen_for_messages (줄 단위 헤더 + size 바이트 문서 본문)
#
# 문서 폴더 (client.py가 있는 client 폴더 아래)
#   client/latest/<방>/<문서>   서버에서 받은 최신본
#   client/work/<문서>          내가 메모장으로 편집하는 작업본 (없으면 /edit 할 때 latest를 복사, 제출에 성공하면 삭제)
#   /view 는 latest의 최신본을 메모장으로 연다
# ================ 코드 읽는 순서 ================
# 1. 맨 아래 __main__       : 서버 접속, 로그인, 명령 입력 (보내는 쪽)
# 2. request -> send       : 입력한 명령을 요청으로 바꿔 전송
# 3. listen_for_messages   : 서버가 보낸 데이터를 한 줄씩 나눔 (받는 쪽)
# 4. on_line               : 응답인지 push인지 구분
# 5. on_success/on_fail/on_update : 결과를 저장하고 화면에 출력
# ================================================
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
# 필드 구분 문자: 모든 메시지는 메소드:필드1:필드2:...:필드n\n 형식
SEP = ':'
# 헤더와 채팅은 UTF-8로 인코딩해서 전송
ENC = 'utf-8'
# ID, 방 제목, 문서 제목에 쓸 수 없는 문자 (':'는 필드 구분, 나머지는 폴더/파일 이름에 쓸 수 없음)
BAD_CHARS = set('\\/:*?"<>|')

stop_event = Event()
CLEAR_INPUT_LINE = '\x1b[1A\x1b[2K'   # 커서를 한 줄 위로 올리고 그 줄을 지우는 ANSI 코드
state_lock = Lock()      # 메인 스레드와 수신 스레드가 함께 쓰는 상태
state = {
    'id': None,          # 내 ID
    'room': None,        # 현재 들어가 있는 방
    'easy': False,       # 해설 모드
}
# 보낸 요청 (메소드, 정보): 응답에는 메소드가 없지만 요청한 순서대로 오므로 앞에서부터 꺼내 짝을 맞춘다
pending = deque()
drafts = {}              # {문서: 방}  /edit 으로 만든 작업본이 어느 방의 문서인지 (/submit 때 다른 방에 제출하지 않도록 확인)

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


# [역할] 요청 한 개를 서버로 전송: 메소드:필드1:필드2\n + 본문
# [인자] fields: 메소드와 필드들 (개수 자유), body: 뒤에 붙일 문서 본문 (EDIT에서만 사용)
# [예시] send(sock, 'JOIN', 'kim', '팀플') → JOIN:kim:팀플\n
def send(sock, *fields, body=b''):
    sock.sendall((SEP.join(fields) + '\n').encode(ENC) + body)


# [역할] 보낸 요청을 pending에 기록한 뒤 send로 전송 (로그인 이후의 모든 요청이 사용)
# [인자] info: 응답을 받았을 때 필요한 정보 (방 이름, 문서 이름, 메시지 등)
# [핵심] 응답은 SUCCESS:[문구]뿐이라 어떤 요청의 결과인지 적혀 있지 않다
#        서버가 요청 순서대로 응답하므로, 보낸 순서대로 기록해 두고 on_line에서 앞에서부터 꺼내 짝을 맞춘다
def request(sock, *fields, body=b'', **info):
    if fields[0] == 'EDIT':
        info.update(room=fields[2], doc=fields[3], body=body)   # 성공하면 제출한 내용을 latest에 저장
    with state_lock:
        pending.append((fields[0], info))
    send(sock, *fields, body=body)


# ---------------- 파일 ----------------
# [역할] ID, 방 제목, 문서 제목으로 쓸 수 있는 이름인지 검사 (맞으면 True)
# [사용] 보내기 전에 입력값 검사, 받은 이름으로 파일을 만들기 전에 안전한지 검사
def valid_name(name):
    return (0 < len(name) <= 50 and name == name.strip() and not name.endswith(('.', '.part'))
            and name.isprintable() and not (set(name) & BAD_CHARS))


# [역할] 최신본 폴더 경로 client/latest/<방> 을 반환 (폴더가 없으면 만든다)
def latest_dir(room):
    path = os.path.join(BASE, 'latest', room)
    os.makedirs(path, exist_ok=True)
    return path


# [역할] 최신본 파일 경로 client/latest/<방>/<문서> 를 반환
def latest_path(room, doc):
    return os.path.join(latest_dir(room), doc)


# [역할] 작업본 파일 경로 client/work/<문서> 를 반환 (폴더가 없으면 만든다)
def work_path(doc):
    os.makedirs(WORK_DIR, exist_ok=True)
    return os.path.join(WORK_DIR, doc)


# [역할] 파일이 읽기 전용이면 쓰기 가능으로 바꾼다 (덮어쓰거나 삭제하기 전에 사용)
def make_writable(path):
    if os.path.exists(path):
        os.chmod(path, stat.S_IREAD | stat.S_IWRITE)


# [역할] latest/<방> 안의 파일을 정리. 방마다 문서가 1개이므로 예전 문서를 지운다
# [인자] keep: 남겨 둘 문서 이름 (None이면 모두 삭제)
def clear_latest(room, keep=None):
    # 방마다 문서 1개: latest/<방> 에서 keep 이외의 파일을 정리
    folder = latest_dir(room)
    for name in os.listdir(folder):
        path = os.path.join(folder, name)
        if name != keep and os.path.isfile(path):
            make_writable(path)
            os.remove(path)


# [역할] 서버에서 받은 문서를 latest/<방>/<문서>에 저장
# [핵심] .part 임시 파일에 다 쓴 뒤 이름을 바꿔서, 저장 도중 멈춰도 기존 문서가 깨지지 않는다
def save_latest(room, doc, body):
    path = latest_path(room, doc)
    with open(path + '.part', 'wb') as f:
        f.write(body)
    make_writable(path)
    os.replace(path + '.part', path)
    clear_latest(room, keep=doc)


# [역할] 파일을 Windows 메모장으로 연다. Popen은 메모장이 닫힐 때까지 기다리지 않아 채팅을 계속할 수 있다
def open_notepad(path):
    if os.name == 'nt':
        subprocess.Popen(['notepad.exe', path])       # 메모장을 띄우고 터미널은 계속 사용
    else:
        print(f'(메모장 자동 실행은 Windows에서만 동작합니다) 파일 위치: {path}')


# [역할] 문서 내용을 터미널에 테두리와 함께 출력
def print_doc(doc, body):
    text = body.decode(ENC, errors='replace')
    print(f'┌──── {doc} ────')
    print(text if text.strip() else '(빈 문서)')
    print('└' + '─' * 20)


# [역할] 내가 편집 중인데 새 최신본이 도착하면, 작업본은 그대로라고 안내 (문서 동시 수정 상황)
def warn_draft(room, doc):
    if drafts.get(doc) == room and os.path.exists(work_path(doc)):
        print('※ 편집 중인 작업본은 그대로 두었습니다. /view 로 최신본을, /edit 로 작업본을 열어 비교하세요.')


# [역할] 제출에 성공한 작업본을 work에서 지운다 (이제 latest와 같은 내용이므로)
# [인자] body: 제출한 본문
# [핵심] 제출한 뒤 메모장에서 더 고쳐 저장했다면 내용이 달라지므로 지우지 않고 남겨 둔다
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

FAIL_REASONS = {     # FAIL:[문구] 의 문구 -> 오류 설명
    'Incorrect Format': '요청 형식이 올바르지 않습니다. (이름에 쓸 수 없는 문자가 있음)',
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


# [역할] FAIL 문구를 사용자가 읽을 수 있는 오류 문장으로 바꾼다
# [예시] describe_fail('JOIN', 'Not Found Room Name') → [오류] 방 입장 실패: 존재하지 않는 방입니다. ...
def describe_fail(method, phrase):
    name = METHOD_NAMES.get(method, '요청')
    return f'[오류] {name} 실패: ' + FAIL_REASONS.get(phrase, f'알 수 없는 오류 ({phrase})')


# ---------------- 수신 스레드 ----------------
# [역할] 서버에서 받은 한 줄을 해석해서 알맞은 함수로 넘긴다 (서버의 msg_proc에 해당하는 수신 쪽 핵심 함수)
# [분류] SUCCESS/FAIL → 내 요청의 응답: pending에서 요청을 꺼내 on_success / on_fail로 처리
#        UPDATE/MSG/WHISPER/EXPLAIN → 서버의 push: 바로 처리하고 응답하지 않음
# [반환] 뒤에 문서 본문이 오면 (본문 크기, 본문을 다 받은 뒤 부를 함수), 본문이 없으면 None
def on_line(text):
    code = text.split(SEP, 1)[0]
    if code in ('SUCCESS', 'FAIL'):                    # 내 요청에 대한 응답
        with state_lock:
            method, info = pending.popleft() if pending else ('', {})
        if code == 'FAIL':
            on_fail(method, info, text.partition(SEP)[2])
            return None
        return on_success(method, info, text.split(SEP)[1:])

    if code == 'UPDATE':                               # push UPDATE:[cid]:[room]:[doc]:[size]\n + 본문
        _, cid, room, doc, size = text.split(SEP, 4)
        check_names(room, doc)
        return int(size), lambda body: on_update(cid, room, doc, body)

    # maxsplit: 마지막 필드(message, description) 안의 ':'는 그대로 둔다
    if code == 'MSG':                                  # push MSG:[cid]:[room]:[message]\n
        _, cid, room, message = text.split(SEP, 3)
        print(f'[{room}] {cid}: {message}')
    elif code == 'WHISPER':                            # push WHISPER:[cid]:[room]:[to_cid]:[message]\n
        _, cid, room, _, message = text.split(SEP, 4)
        print(f'(귓속말) {cid}: {message}')
    elif code == 'EXPLAIN':                            # push EXPLAIN:[term]:[description]\n (바로 앞 채팅의 용어 설명)
        _, term, desc = text.split(SEP, 2)
        print(f'    └ {term}: {desc}')
    elif text:
        print(text)                                    # 알 수 없는 메시지는 그대로 출력
    return None


# [역할] 서버에서 받은 방/문서 이름이 안전한지 검사하고, 이상하면 예외 발생 (엉뚱한 경로에 파일이 생기는 것 방지)
def check_names(*names):
    # 받은 이름으로 파일을 만들기 전에 다른 경로를 가리키지 않는지 확인
    for name in names:
        if not valid_name(name):
            raise ValueError('잘못된 이름: ' + name)


# [역할] 성공 응답 처리: 요청 종류(method)에 따라 상태를 바꾸고 파일을 저장하거나 화면에 안내
# [인자] method/info: request에서 기록해 둔 요청 정보, fields: SUCCESS 뒤의 [문구, 필드...]
# [반환] JOIN(문서가 있을 때)과 NEWDOC은 본문이 이어지므로 (크기, 함수), 나머지는 None
def on_success(method, info, fields):
    # fields: SUCCESS 다음의 [문구, 필드...]
    room, doc = info.get('room'), info.get('doc')

    if method == 'ROOMS':                              # SUCCESS:Request Rooms:[room1]:[room2]:...
        print('방 목록:', ', '.join(fields[1:]) or '(없음)')

    elif method == 'NEWROOM':
        with state_lock:
            state['room'] = room
        clear_latest(room)
        print(f'방 [{room}]을 만들고 입장했습니다. /newdoc 문서제목 으로 문서를 만들어 보세요.')

    elif method == 'JOIN':
        if len(fields) == 3:                           # SUCCESS:Joined Room:[doc]:[size]\n + 본문
            check_names(fields[1])
            return int(fields[2]), lambda body: on_joined(room, fields[1], body)
        with state_lock:                               # SUCCESS:Joined Room\n (문서 없음)
            state['room'] = room
        clear_latest(room)
        print(f'방 [{room}]에 입장했습니다. 아직 문서가 없습니다. /newdoc 문서제목 으로 만들어 보세요.')

    elif method in ('LEAVE', 'DELROOM'):
        with state_lock:
            if state['room'] == room:
                state['room'] = None
        print(f'방 [{room}]에서 나왔습니다.' if method == 'LEAVE' else f'방 [{room}]을 삭제했습니다.')

    elif method == 'NEWDOC':                           # SUCCESS:New Document:[size]\n + 본문
        return int(fields[1]), lambda body: on_new_doc(room, doc, body)

    elif method == 'EDIT':
        body = info['body']
        save_latest(room, doc, body)                   # 내가 제출한 내용이 최신본
        clear_draft(room, doc, body)                   # 제출한 작업본 정리 → 다음 /edit 은 최신본에서 시작
        print(f'{doc} 수정본을 제출했습니다. 같은 방 참가자에게 배포됩니다.')
        print_doc(doc, body)                           # 다른 참가자가 UPDATE로 받은 것과 같은 최신본을 내 터미널에도 출력

    elif method == 'RENAME':
        new = info['new']
        os.replace(latest_path(room, doc), latest_path(room, new))
        print(f'문서 이름을 {doc}에서 {new}(으)로 바꿨습니다.')

    elif method == 'SEND':                             # 전송에 성공한 내 메시지도 [방] 이름: 메시지 형태로 표시
        print(f"[{room}] {state['id']}: {info['message']}")

    elif method == 'WHISPER':                          # 전송에 성공한 내 귓속말은 (발신) 받는ID: 메시지 형태로 표시
        print(f"(발신) {info['to']}: {info['message']}")

    elif method == 'EASY':
        with state_lock:
            state['easy'] = info['mode'] == 'ON'
        print('해설 모드 켜짐: 상대방 채팅의 전공 용어를 풀이합니다.' if state['easy'] else '해설 모드 꺼짐')
    return None


# [역할] 실패 응답 처리: 오류를 출력하고, 방이나 문서가 이미 삭제된 경우 내 상태도 맞춘다
# [인자] method/info: 실패한 요청의 정보, phrase: FAIL 뒤의 문구
# [핵심] 명세에는 방 삭제, 문서 삭제를 다른 참가자에게 알리는 push가 없다 (문서 이름 변경은 UPDATE로 받음)
#        그래서 다른 사람이 지운 사실은 내 요청이 Not Found로 실패했을 때 알게 되고, 여기서 상태를 정리한다
def on_fail(method, info, phrase):
    print(describe_fail(method, phrase))
    room = info.get('room')
    if method == 'EDIT':
        print('    작업본(work)은 그대로 남아 있습니다.')
    elif method == 'SEND':
        print(f"    보내지 못한 메시지: {info['message']}")
    if method != 'JOIN' and phrase in ('Not Found Room Name', 'Not Found Client'):
        with state_lock:                               # 방이 삭제된 경우: 방에서 나온 상태로 맞춘다
            if state['room'] == room:
                state['room'] = None
        print('    방이 삭제되었거나 방에서 나온 상태입니다. /rooms 로 방 목록을 확인하세요.')
    elif phrase == 'Not Found Document Name':
        clear_latest(room)                             # 다른 사람이 문서를 삭제한 경우
        print(f'    /join {room} 으로 서버의 최신 문서를 다시 받으세요.')


# [역할] 방 입장 성공 후 문서 본문까지 다 받았을 때: latest에 저장하고 터미널에 출력
def on_joined(room, doc, body):
    save_latest(room, doc, body)
    with state_lock:
        state['room'] = room
    print(f'방 [{room}]에 입장했습니다.')
    print_doc(doc, body)
    warn_draft(room, doc)


# [역할] 내가 만든 새 문서의 본문을 다 받았을 때: latest에 저장하고 터미널에 출력 (방 입장 때와 같은 형식)
def on_new_doc(room, doc, body):
    save_latest(room, doc, body)
    print(f'문서 {doc}을(를) 만들었습니다. /edit 으로 편집하세요.')
    print_doc(doc, body)


# [역할] 다른 사람이 만들거나, 수정하거나, 이름을 바꾼 문서(UPDATE)를 다 받았을 때: latest에 저장하고 터미널에 출력
# [핵심] work 폴더는 건드리지 않으므로 내가 편집 중인 내용은 사라지지 않는다
#        이름이 바뀐 경우 save_latest가 latest/<방>의 예전 이름 파일을 지워서 문서가 1개로 유지된다
def on_update(cid, room, doc, body):
    save_latest(room, doc, body)
    print(f'\n{cid}님의 문서를 받았습니다: {doc} ({len(body)} bytes)')
    print_doc(doc, body)
    warn_draft(room, doc)


# [역할] 서버가 보내는 데이터를 계속 받는 수신 스레드 (메인 스레드가 입력을 기다리는 동안에도 동작)
# [인자] buf: 로그인 때 받고 남은 바이트 (이어서 처리)
# [순서] 문서 본문을 받는 중이면 → size 바이트가 모일 때까지 기다렸다가 처리
#        아니면 → '\n'까지 한 줄을 꺼내 on_line으로 처리
# [핵심] 본문 안에 '\n'이나 ':'가 있어도 명령으로 해석하지 않도록, 본문 구간과 텍스트 구간을 구분한다
def listen_for_messages(sock, buf):
    size, on_body = 0, None       # 문서 본문 수신 중이면 본문 크기와 처리 함수
    try:
        while not stop_event.is_set():
            while True:
                if on_body:                                    # 문서 본문 구간: 텍스트로 해석하지 않음
                    if len(buf) < size:
                        break
                    body = bytes(buf[:size])
                    del buf[:size]
                    done, on_body = on_body, None
                    done(body)
                elif b'\n' in buf:                             # 헤더/텍스트 한 줄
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
# [역할] 현재 방의 문서 이름을 latest 폴더에서 찾는다
# [핵심] 방마다 문서가 1개라 /edit, /submit 등에서 문서 제목을 입력받지 않아도 문서를 알 수 있다
# [반환] 문서 이름, 문서가 없으면 안내를 출력하고 None
def room_doc(room):
    # 방마다 문서 1개: latest/<방> 안의 파일이 현재 방의 문서
    docs = sorted(n for n in os.listdir(latest_dir(room)) if not n.endswith('.part'))
    if not docs:
        print('이 방에는 아직 문서가 없습니다. /newdoc 문서제목 으로 만들어 주세요.')
        return None
    return docs[0]


# [명령] /doc : 최신본의 내용을 터미널에 출력
def cmd_doc(room, doc):
    with open(latest_path(room, doc), 'rb') as f:
        print_doc(doc, f.read())


# [명령] /edit : work의 작업본을 메모장으로 연다 (서버와 통신하지 않음, 최신본은 /view 로 본다)
# [순서] work에 작업본이 있으면 → 그대로 다시 연다 (편집 중인 내용 보호)
#        없으면 → latest의 문서를 work에 동일하게 생성한 뒤 연다
# [핵심] /submit 이 성공하면 작업본을 지우므로, 제출 후 다음 /edit 은 최신본에서 시작한다
#        work 폴더에는 방 구분이 없으므로, 어느 방의 문서인지 drafts에 적어 두고 확인한다
def cmd_edit(room, doc):
    work = work_path(doc)
    if os.path.exists(work):
        if drafts.get(doc, room) != room:                 # 다른 방에서 편집하던 같은 이름의 작업본은 건드리지 않음
            print(f'방 [{drafts[doc]}]에서 편집하던 같은 이름의 작업본이 있습니다. 그 방에서 먼저 제출하세요: {work}')
            return
        print('편집 중인 작업본을 다시 엽니다. (최신본은 /view 로 확인)')
    else:
        shutil.copyfile(latest_path(room, doc), work)     # latest의 문서를 work에 동일하게 생성
    drafts[doc] = room
    open_notepad(work)
    print('메모장에서 저장한 뒤 /submit 을 입력하면 제출됩니다.')


# [명령] /submit : work의 작업본을 읽어 EDIT 요청으로 서버에 제출
# [참고] 결과는 여기서 기다리지 않고, 수신 스레드의 on_success / on_fail에서 처리된다
def cmd_submit(sock, myID, room, doc):
    work = work_path(doc)
    if not os.path.isfile(work) or drafts.get(doc) != room:
        print('이 방에서 편집한 작업본이 없습니다. 먼저 /edit 으로 편집하세요.')
        return
    with open(work, 'rb') as f:
        body = f.read()
    # 요청 EDIT:[cid]:[room]:[doc]:[size]\n + 본문
    request(sock, 'EDIT', myID, room, doc, str(len(body)), body=body)


# [명령] /view : latest 폴더의 최신본을 메모장으로 연다 (편집 중인 작업본과 비교용, 명세의 문서 동시 수정 상황)
def cmd_view(room, doc):
    open_notepad(latest_path(room, doc))


# ---------------- 로그인 ----------------
# [역할] 로그인 또는 회원가입 메뉴를 보여 주고, 로그인에 성공할 때까지 반복
# [인자] buf: 수신 버퍼 (남은 데이터는 수신 스레드가 이어서 사용)
# [반환] 로그인한 ID
# [참고] 아직 수신 스레드를 시작하기 전이라 여기서 직접 recv로 응답을 받는다
def login(sock, buf):
    # [역할] 로그인 과정에서 요청 하나를 보내고 응답 한 줄을 기다린다 (성공하면 True)
    def ask(*fields):
        # 요청을 보내고 응답 한 줄을 받아 성공 여부를 반환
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
        # 요청 REG:[cid]\n
        if menu == '2':
            if not ask('REG', myID):
                continue
            print('회원가입했습니다.')
        # 요청 LOG:[cid]\n (회원가입에 성공하면 바로 로그인)
        if ask('LOG', myID):
            return myID


# [프로그램 시작] 서버 접속 → 로그인 → 수신 스레드 시작 → 메인 스레드는 명령을 입력받아 요청 전송 (종료할 때까지 반복)
# [실행] python client.py [서버IP] [포트]  (생략하면 HOST, PORT 기본값 127.0.0.1, 5000)
if __name__ == '__main__':
    if os.name == 'nt':
        os.system('')      # Windows 콘솔에서 ANSI 코드(입력 줄 지우기)를 쓸 수 있게 켠다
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
                # 요청 ROOMS:[cid]\n
                request(sock, 'ROOMS', myID)
            elif cmd in ('/create', '/join'):
                if not valid_name(arg):
                    print(f'형식: {cmd} 방제목  (\\ / : * ? " < > | 사용 불가)')
                    continue
                # 요청 NEWROOM:[cid]:[room]\n 또는 JOIN:[cid]:[room]\n
                request(sock, 'NEWROOM' if cmd == '/create' else 'JOIN', myID, arg, room=arg)
            elif cmd == '/easy':
                mode = 'OFF' if easy else 'ON'
                # 요청 EASY:[cid]:[ON|OFF]\n
                request(sock, 'EASY', myID, mode, mode=mode)
            elif not msg.strip():
                continue
            elif room is None:
                print('먼저 /create 방제목 또는 /join 방제목 으로 방에 들어가세요. (/rooms 로 방 목록 확인)')
            elif cmd == '/leave':
                # 요청 LEAVE:[cid]:[room]\n
                request(sock, 'LEAVE', myID, room, room=room)
            elif cmd == '/delroom':
                if arg != room:                            # 실수로 지우지 않도록 방 제목을 직접 입력해야 한다
                    print(f'방과 문서가 모두 삭제됩니다. 삭제하려면 /delroom {room} 을 입력하세요.')
                    continue
                # 요청 DELROOM:[cid]:[room]\n
                request(sock, 'DELROOM', myID, room, room=room)
            elif cmd == '/newdoc':
                if not valid_name(arg):
                    print('형식: /newdoc 문서제목  (예: /newdoc 회의록.txt)')
                    continue
                # 요청 NEWDOC:[cid]:[room]:[doc]\n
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
                    # 요청 RENAME:[cid]:[room]:[doc]:[new]\n
                    request(sock, 'RENAME', myID, room, doc, arg, room=room, doc=doc, new=arg)
            elif cmd == '/w':
                to_id, _, text = arg.partition(' ')
                if not to_id or not text or SEP in to_id:
                    print('형식: /w 상대ID 메시지')
                    continue
                if sys.stdin.isatty():
                    print(CLEAR_INPUT_LINE, end='', flush=True)  # 입력한 줄을 지우고, 성공 응답을 받으면 (발신) 받는ID: 메시지로 다시 출력
                # 요청 WHISPER:[cid]:[room]:[to_cid]:[message]\n
                request(sock, 'WHISPER', myID, room, to_id, text, room=room, to=to_id, message=text)
            elif cmd.startswith('/'):
                print('알 수 없는 명령어입니다. /help 로 확인하세요.')
            else:
                if sys.stdin.isatty():
                    print(CLEAR_INPUT_LINE, end='', flush=True)  # 입력한 줄을 지우고, 성공 응답을 받으면 [방] 이름: 메시지로 다시 출력
                # 요청 SEND:[cid]:[room]:[message]\n
                request(sock, 'SEND', myID, room, msg, room=room, message=msg)
    except (KeyboardInterrupt, EOFError):         # Ctrl+C (Windows에서는 EOFError로 들어오기도 함)
        print('\nCtrl+C 입력: 종료합니다.')
    except OSError as e:
        print('송신 에러:', e)

    stop_event.set()
    sock.close()           # 연결을 닫으면 서버가 로그아웃과 방 퇴장을 처리한다
    print('종료')
