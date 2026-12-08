# Co-Text 서버 (문서 공동 편집 프로토콜)
# 수업 예제(8_Server_pro_file.py)의 구조를 따른다.
#   client_acpt -> client_com(줄 단위 버퍼 처리) -> msg_proc(텍스트 요청)
#                                               -> handle_edit(헤더 + size 바이트 본문, 예제의 handle_file과 같은 방식)
# 저장 위치: server/rooms/<방>/<문서> (방마다 문서 1개), server/clients.txt (회원가입한 ID)
#
# [계정] REG:[cid]  LOG:[cid]
# [방]   ROOMS:[cid]  NEWROOM:[cid]:[room]  JOIN:[cid]:[room]  LEAVE:[cid]:[room]  DELROOM:[cid]:[room]
# [문서] NEWDOC:[cid]:[room]:[doc]  EDIT:[cid]:[room]:[doc]:[size] + 본문
#        RENAME:[cid]:[room]:[doc]:[new]
# [채팅] SEND:[cid]:[room]:[message]  WHISPER:[cid]:[room]:[to_cid]:[message]  EASY:[cid]:[ON|OFF]
# [응답] SUCCESS:[문구]  FAIL:[문구]
# [push] UPDATE:[cid]:[room]:[doc]:[size] + 본문  MSG:[cid]:[room]:[message]  EXPLAIN:[term]:[description]
# ================ 코드 읽는 순서 ================
# 1. 맨 아래 __main__      : 서버 시작
# 2. client_acpt          : 접속을 받아 클라이언트마다 스레드 생성
# 3. client_com           : 받은 바이트를 한 줄씩 나눔
# 4. msg_proc/handle_edit : 요청을 해석하고 처리
# 5. success/fail/push    : 결과를 전송
# ================================================
from socket import *
from threading import Thread, Lock
import os
import re
import shutil

HOST = ''
PORT = 5000
BUFSIZE = 1024
ADDR = (HOST, PORT)
# 필드 구분 문자: 모든 메시지는 메소드:필드1:필드2:...:필드n\n 형식
SEP = ':'
# 헤더와 채팅은 UTF-8로 인코딩해서 전송
ENC = 'utf-8'
# ID, 방 제목, 문서 제목에 쓸 수 없는 문자 (':'는 필드 구분, 나머지는 폴더/파일 이름에 쓸 수 없음)
BAD_CHARS = set('\\/:*?"<>|')
RESERVED = {'CON', 'PRN', 'AUX', 'NUL'} | {f'{d}{i}' for d in ('COM', 'LPT') for i in range(1, 10)}  # Windows 예약 이름
BASE = os.path.dirname(os.path.abspath(__file__))
DOC_DIR = os.path.join(BASE, 'rooms')
ACCOUNT_FILE = os.path.join(BASE, 'clients.txt')

# 해설 모드에서 사용하는 전공 용어 사전 (필요한 용어를 추가해서 사용)
TERMS = {
    'API': '프로그램끼리 기능을 주고받기 위해 정해 둔 호출 규칙',
    'TCP': '데이터가 순서대로, 빠짐없이 도착하도록 보장하는 연결형 전송 프로토콜',
    'UDP': '연결 없이 빠르게 보내지만 도착과 순서를 보장하지 않는 전송 프로토콜',
    'IP': '네트워크에서 컴퓨터를 찾아가기 위한 주소 체계',
    '포트': '한 컴퓨터 안에서 어떤 프로그램에 데이터를 전달할지 구분하는 번호',
    '소켓': '프로그램이 네트워크로 데이터를 주고받을 때 사용하는 통신 끝점',
    '프로토콜': '통신하는 쪽끼리 메시지 형식과 순서를 미리 약속한 규칙',
    '스레드': '하나의 프로그램 안에서 동시에 실행되는 작업 흐름',
    '버퍼': '데이터를 처리하기 전에 잠시 모아 두는 메모리 공간',
    '브로드캐스트': '한 번에 여러 대상에게 같은 데이터를 보내는 것',
    '서버': '요청을 받아 처리하고 결과를 돌려주는 프로그램이나 컴퓨터',
    '클라이언트': '서버에 요청을 보내고 결과를 받는 프로그램',
    'HTTP': '웹 브라우저와 웹 서버가 데이터를 주고받는 프로토콜',
    'JSON': '키와 값의 쌍으로 데이터를 표현하는 텍스트 형식',
    'DB': '데이터베이스. 데이터를 체계적으로 저장하고 검색하는 시스템',
    '커밋': 'Git에서 변경 내용을 하나의 기록으로 저장하는 것',
    '배포': '만든 프로그램을 실제 사용자가 쓸 수 있는 환경에 올리는 것',
    '디버깅': '프로그램의 오류 원인을 찾아 고치는 과정',
    '리팩토링': '동작은 그대로 두고 코드 구조를 더 읽기 좋게 고치는 것',
    '프론트엔드': '사용자가 직접 보고 조작하는 화면 부분',
    '백엔드': '화면 뒤에서 데이터 처리와 서버 동작을 맡는 부분',
}


# 접속한 클라이언트 한 명의 정보를 묶어 두는 클래스 (접속할 때마다 client_com에서 하나씩 생성)
class Client:
    # sock: 이 클라이언트와 연결된 소켓. 처음에는 로그인도, 방 입장도 하지 않은 상태
    def __init__(self, sock):
        self.sock = sock
        self.lock = Lock()      # 메시지 하나(헤더+본문)를 한 덩어리로 보내기 위한 락
        self.cid = None         # 로그인한 ID
        self.room = None        # 들어가 있는 방
        self.easy = False       # 해설 모드


accounts = set()    # 회원가입한 cid
clients = {}        # {로그인한 cid: Client}
rooms = {}          # {방 제목: set(cid)}
room_locks = {}     # {방 제목: Lock}  같은 방의 문서 저장/배포/삭제를 한 번에 하나씩 처리
state_lock = Lock() # accounts, clients, rooms, Client.room 을 바꿀 때 사용


# ---------------- 전송 ----------------
# [역할] 바이트 데이터를 클라이언트 한 명에게 전송. 서버의 모든 전송은 결국 이 함수를 거친다
# [인자] client: 받을 클라이언트, data: 보낼 바이트 (헤더 또는 헤더+본문)
# [핵심] 여러 스레드가 같은 소켓에 동시에 보내면 데이터가 섞이므로, 락을 잡은 스레드만 보낼 수 있다
def send_raw(client, data):
    with client.lock:                       # 다른 스레드의 메시지가 중간에 끼어들지 않게 한다
        client.sock.sendall(data)


# [역할] 요청한 클라이언트에게 성공 응답 전송: SUCCESS:[문구]:[필드...]\n + 본문
# [인자] fields: 문구와 추가 필드 (개수 자유), body: 뒤에 붙일 문서 본문 (없으면 빈 바이트)
# [예시] success(client, 'New Room')                       → SUCCESS:New Room\n
#        success(client, 'Joined Room', 'a.txt', '5', body=b'hello') → SUCCESS:Joined Room:a.txt:5\nhello
def success(client, *fields, body=b''):
    send_raw(client, (SEP.join(('SUCCESS',) + fields) + '\n').encode(ENC) + body)


# [역할] 요청한 클라이언트에게 실패 응답 전송: FAIL:[문구]\n
# [인자] phrase: 명세에 정해진 실패 문구 (예: 'Empty Room Name')
def fail(client, phrase):
    send_raw(client, f'FAIL{SEP}{phrase}\n'.encode(ENC))


# [역할] 요청하지 않은 다른 클라이언트에게 서버가 먼저 전송 (UPDATE, MSG, WHISPER, EXPLAIN)
# [호출] push_update(UPDATE), push_chat(MSG, WHISPER + EXPLAIN)
# [핵심] 상대와 연결이 끊겨 실패해도, 요청한 사람의 스레드는 멈추지 않도록 예외를 여기서 처리한다
#        shutdown하면 상대를 담당하는 client_com의 recv가 끝나면서 그쪽에서 정리된다
def push(client, data):
    try:
        send_raw(client, data)
    except OSError:                         # 보내다 실패하면 메시지 경계가 깨졌으므로 연결을 끊는다
        try:
            client.sock.shutdown(SHUT_RDWR)
        except OSError:
            pass


# [역할] 새 문서를 같은 방의 다른 클라이언트 모두에게 배포: UPDATE:[cid]:[room]:[doc]:[size]\n + 본문
# [인자] cid: 문서를 만들거나 고친 사람 (본인에게는 보내지 않음), body: 문서 내용 (바이트)
# [호출] 명세대로 문서 생성, 문서 수정, 문서 이름 변경에 성공했을 때: msg_proc의 NEWDOC과 RENAME, handle_edit(EDIT)
def push_update(cid, room, doc, body):
    pkt = f'UPDATE{SEP}{cid}{SEP}{room}{SEP}{doc}{SEP}{len(body)}\n'.encode(ENC) + body
    for m in members_of(room, exclude=cid):
        push(m, pkt)


# [역할] 채팅(MSG) 또는 귓속말(WHISPER) 한 줄을 상대 한 명에게 전송
# [인자] target: 받을 클라이언트, line: 완성된 메시지 한 줄, message: 용어를 찾을 채팅 내용
# [핵심] 상대가 해설 모드면 EXPLAIN:[term]:[description]\n 을 뒤에 붙여 한 번에 보낸다
#        따로 보내면 그 사이에 다른 사람의 채팅이 끼어들 수 있기 때문
def push_chat(target, line, message):
    lines = [line]
    if target.easy:
        lines += [f'EXPLAIN{SEP}{term}{SEP}{desc}' for term, desc in find_terms(message)]
    push(target, ('\n'.join(lines) + '\n').encode(ENC))


# [역할] 채팅 내용에서 TERMS 사전에 등록된 전공 용어를 찾는다
# [반환] [(용어, 설명), ...] 목록, 없으면 빈 목록
# [호출] push_chat (상대가 해설 모드일 때만)
def find_terms(message):
    found = []
    for term, desc in TERMS.items():
        if term.isascii():   # 영문 약어는 단어 단위로만 찾는다 (ZIP 안의 IP 등 제외)
            hit = re.search(r'(?<![A-Za-z])' + re.escape(term) + r'(?![A-Za-z])', message, re.I)
        else:
            hit = term in message
        if hit:
            found.append((term, desc))
    return found


# ---------------- 방/문서 ----------------
# [역할] 방에 들어와 있는 클라이언트 목록을 구한다
# [인자] exclude: 목록에서 뺄 cid (보통 요청한 본인)
# [반환] Client 객체의 리스트, 방이 없으면 빈 리스트
def members_of(room, exclude=None):
    with state_lock:
        return [clients[c] for c in rooms.get(room, ()) if c != exclude and c in clients]


# [역할] 방마다 하나씩 있는 락을 가져온다 (없으면 새로 만든다)
# [사용] with room_lock(room): 안에서는 같은 방의 작업을 한 번에 한 명만 처리
# [핵심] 두 사람이 동시에 문서를 제출해도 저장한 순서와 배포하는 순서가 같아진다
def room_lock(room):
    return room_locks.setdefault(room, Lock())


# [역할] ID, 방 제목, 문서 제목으로 쓸 수 있는 이름인지 검사
# [조건] 1~50자, 앞뒤 공백 없음, '.'이나 '.part'로 끝나지 않음, Windows 예약 이름 아님, 금지 문자 없음
# [핵심] 이름이 폴더/파일 이름이 되므로 '../' 같은 값으로 다른 경로에 접근하는 것을 막는다
def valid_name(name):
    return (0 < len(name) <= 50 and name == name.strip() and not name.endswith(('.', '.part'))
            and name.split('.')[0].upper() not in RESERVED
            and name.isprintable() and not (set(name) & BAD_CHARS))


# [역할] 문서가 저장된 전체 경로를 만든다 → server/rooms/<방>/<문서>
def doc_path(room, doc):
    return os.path.join(DOC_DIR, room, doc)


# [역할] 방의 문서 이름을 구한다 (방마다 문서는 1개)
# [반환] 문서 이름, 문서가 없으면 None
# [참고] '.part'는 저장 중인 임시 파일이라 제외한다
def room_doc(room):
    folder = os.path.join(DOC_DIR, room)
    docs = sorted(n for n in os.listdir(folder)
                  if os.path.isfile(os.path.join(folder, n)) and not n.endswith('.part'))
    return docs[0] if docs else None


# [역할] 문서 파일을 바이트로 읽어서 반환 (size가 바이트 수이므로 'rb'로 읽는다)
def read_doc(room, doc):
    with open(doc_path(room, doc), 'rb') as f:
        return f.read()


# [역할] 클라이언트를 현재 방의 참가자 목록에서 뺀다 (명세에 퇴장 안내 메시지가 없으므로 다른 사람에게는 보내지 않음)
# [호출] LEAVE 요청, 다른 방으로 옮길 때(NEWROOM, JOIN), 연결이 끊겼을 때(remove_client)
def leave_room(client):
    with state_lock:
        room = client.room
        if room is None:
            return
        client.room = None
        if room in rooms:
            rooms[room].discard(client.cid)


# ---------------- 요청 검사: 문제가 있으면 FAIL 문구, 없으면 None ----------------
# [역할] 요청한 cid가 이 연결로 로그인한 ID인지 검사 (방에 들어가지 않아도 되는 요청에 사용)
# [반환] 문제가 있으면 FAIL 문구, 없으면 None  ※ 아래 check_ 함수도 모두 같은 방식
# [핵심] 소켓에 등록된 ID와 비교하므로 다른 사람의 cid를 적어 보내는 것을 막을 수 있다
def check_client(client, cid):
    if not cid:
        return 'Empty Client'
    if client.cid != cid:                   # 이 연결로 로그인한 ID가 아니면 거부
        return 'Unregistered Client'
    return None


# [역할] 방 제목이 비어 있는지, 실제로 있는 방인지 검사
# [반환] 'Empty Room Name' / 'Not Found Room Name' / None(정상)
def check_room(room):
    if not room:
        return 'Empty Room Name'
    if room not in rooms:
        return 'Not Found Room Name'
    return None


# [역할] 요청한 클라이언트가 그 방에 들어와 있는지 검사 (채팅, 문서, 방 퇴장/삭제에 사용)
# [순서] cid가 비었는지 → 방이 있는지(check_room) → 그 방에 있는 사람인지
def check_member(client, cid, room):
    if not cid:
        return 'Empty Client'
    error = check_room(room)
    if error:
        return error
    if client.cid != cid or client.room != room:
        return 'Not Found Client'           # 해당 방에 존재하지 않는 클라이언트
    return None


# [역할] 방 검사(check_member)에 더해 문서 이름까지 검사 (EDIT, RENAME에 사용)
# [순서] check_member → 문서 제목이 비었는지 → 그 방의 문서 이름과 같은지
def check_doc(client, cid, room, doc):
    error = check_member(client, cid, room)
    if error:
        return error
    if not doc:
        return 'Empty Document Name'
    if doc != room_doc(room):
        return 'Not Found Document Name'
    return None


# [역할] 받은 한 줄에서 메소드를 떼고 나머지를 필드 count개로 나눈다
# [인자] count: 메소드 뒤의 필드 수, free_text: 마지막 필드에 ':'를 허용할지 (message만 True)
# [반환] 필드 리스트, 형식이 틀리면 None
# [예시] parse('JOIN:kim:팀플', 2)                      → ['kim', '팀플']
#        parse('SEND:kim:팀플:회의: 3시', 3, True)      → ['kim', '팀플', '회의: 3시']
def parse(line, count, free_text=False):
    t = line.split(SEP, count)[1:]
    if len(t) != count or (not free_text and SEP in t[-1]):
        return None
    return t


# ---------------- EDIT (헤더 + 문서 본문) ----------------
# [역할] EDIT 요청 처리: 문서 본문을 받아 저장하고 같은 방에 배포 (수업 예제의 handle_file 역할)
# [인자] buf: 헤더 뒤에 이미 받아 둔 바이트(본문의 앞부분일 수 있음), header: EDIT 헤더 한 줄
# [반환] 본문을 다 쓰고 남은 바이트 (다음 메시지의 시작 부분이므로 client_com이 이어서 처리)
# [순서] 1. 헤더 검사  2. size 바이트만큼 본문 수신  3. 방/문서 검사  4. 파일 저장  5. 성공 응답  6. UPDATE 배포
# [핵심] 검사에서 실패할 요청이라도 본문은 끝까지 읽어야 남은 본문을 다음 명령으로 착각하지 않는다
#        size가 숫자가 아니면 본문 길이를 알 수 없으므로 FAIL:Incorrect Format을 보내고 연결을 끊는다
def handle_edit(client, buf, header):
    # EDIT 헤더를 처리하고 size 바이트 본문을 받는다. 본문 뒤에 남은 데이터를 반환.
    # 요청 EDIT:[cid]:[room]:[doc]:[size]\n + 본문
    t = parse(header, 4)
    if t is None:
        fail(client, 'Incorrect Format')
        raise ConnectionError('잘못된 EDIT 헤더')        # 본문 길이를 알 수 없어 이후 데이터를 나눌 수 없다
    cid, room, doc, size_text = t
    if not size_text:
        fail(client, check_doc(client, cid, room, doc) or 'Empty Size')   # 크기가 없으면 본문도 없는 것으로 본다
        return buf
    if not (size_text.isascii() and size_text.isdecimal()):
        fail(client, 'Incorrect Format')
        raise ConnectionError('잘못된 EDIT 크기')
    size = int(size_text)

    # 에러가 있어도 본문은 끝까지 읽어야 다음 메시지와 섞이지 않는다
    parts = []
    remaining = size
    while remaining > 0:
        if not buf:
            buf = client.sock.recv(BUFSIZE)
            if not buf:
                raise ConnectionError('문서 수신 중 연결 종료')
        chunk, buf = buf[:remaining], buf[remaining:]
        remaining -= len(chunk)
        parts.append(chunk)

    body = b''.join(parts)
    with room_lock(room):                   # 저장 순서와 배포 순서를 같게 유지
        error = check_doc(client, cid, room, doc)
        if error:
            fail(client, error)
            return buf
        path = doc_path(room, doc)
        with open(path + '.part', 'wb') as f:
            f.write(body)
        os.replace(path + '.part', path)    # 기존 문서를 받은 문서로 덮어쓴다
        success(client, 'Edited Document')
        push_update(cid, room, doc, body)   # 같은 방의 다른 클라이언트에게 배포
    print(f'문서 수정: [{room}] {doc} {size} bytes by {cid}')
    return buf


# ---------------- 텍스트 요청 ----------------
# [역할] 텍스트 요청 한 줄을 해석하고 처리하는 서버의 핵심 함수 (수업 예제의 msg_proc)
# [인자] client: 요청한 클라이언트, line: '\n'을 뗀 요청 한 줄
# [반환] True: 통신 계속, False: 연결 종료
# [순서] 메소드마다 1. parse로 필드 나누기  2. check_로 검사  3. 문제가 있으면 fail
#        4. 실제 처리  5. success  6. 필요하면 다른 클라이언트에게 push
# [참고] EDIT는 본문이 따라오므로 여기가 아니라 handle_edit에서 처리한다
def msg_proc(client, line):
    # 텍스트 한 줄을 처리한다. False를 반환하면 이 클라이언트와의 통신을 끝낸다.
    if not line:
        return True
    # 첫 필드가 메소드: 메소드에 따라 필드 수와 처리가 정해진다
    method = line.split(SEP, 1)[0].upper()

    try:
        # ======== 계정 ========
        # 요청 REG:[cid]\n → 회원가입, ID를 서버에 저장
        if method == 'REG':
            t = parse(line, 1)
            if t is None:
                fail(client, 'Incorrect Format')
                return True
            cid = t[0]
            if not cid:
                fail(client, 'Empty Client')
            elif not valid_name(cid):
                fail(client, 'Incorrect Format')
            else:
                with state_lock:
                    exists = cid in accounts
                    if not exists:
                        with open(ACCOUNT_FILE, 'a', encoding=ENC) as f:
                            f.write(cid + '\n')
                        accounts.add(cid)
                if exists:
                    fail(client, 'Existing Client')
                else:
                    print('회원가입:', cid)
                    success(client, 'Registered ID')

        # 요청 LOG:[cid]\n → 로그인, 가입된 ID면 클라이언트 소켓을 서버에 저장
        elif method == 'LOG':
            t = parse(line, 1)
            if t is None:
                fail(client, 'Incorrect Format')
                return True
            cid = t[0]
            error = None
            with state_lock:
                if not cid:
                    error = 'Empty Client'
                elif cid not in accounts:
                    error = 'Unregistered Client'
                elif cid in clients or client.cid is not None:
                    error = 'Already Logged In'
                else:
                    clients[cid] = client
                    client.cid = cid
            if error:
                fail(client, error)
            else:
                print('로그인:', cid)
                success(client, 'Logged In')

        # ======== 방 ========
        # 요청 ROOMS:[cid]\n → SUCCESS:Request Rooms:[room1]:[room2]:...\n
        elif method == 'ROOMS':
            t = parse(line, 1)
            error = 'Incorrect Format' if t is None else check_client(client, t[0])
            if error:
                fail(client, error)
            else:
                with state_lock:
                    names = sorted(rooms)
                success(client, 'Request Rooms', *names)

        # 요청 NEWROOM:[cid]:[room]\n → 방 생성 후 만든 사람은 자동 입장
        elif method == 'NEWROOM':
            t = parse(line, 2)
            if t is None:
                fail(client, 'Incorrect Format')
                return True
            cid, room = t
            error = check_client(client, cid)
            if error is None and not room:
                error = 'Empty Room Name'
            if error is None and not valid_name(room):
                error = 'Incorrect Format'
            if error:
                fail(client, error)
                return True
            with room_lock(room):
                with state_lock:             # Windows 폴더는 대소문자를 구분하지 않으므로 함께 비교
                    exists = any(r.lower() == room.lower() for r in rooms)
                    if not exists:
                        os.makedirs(os.path.join(DOC_DIR, room), exist_ok=True)
                        rooms[room] = set()
                if exists:
                    fail(client, 'Existing Room Name')
                    return True
                leave_room(client)           # 다른 방에 있었다면 그 방에서 나온다
                with state_lock:
                    rooms[room].add(cid)
                    client.room = room
                success(client, 'New Room')
            print(f'방 생성: [{room}] by {cid}')

        # 요청 JOIN:[cid]:[room]\n → 문서가 있으면 SUCCESS:Joined Room:[doc]:[size]\n + 본문, 없으면 SUCCESS:Joined Room\n
        elif method == 'JOIN':
            t = parse(line, 2)
            if t is None:
                fail(client, 'Incorrect Format')
                return True
            cid, room = t
            with room_lock(room):            # 입장하는 동안 문서가 바뀌지 않게 한다
                error = check_client(client, cid) or check_room(room)
                if error:
                    fail(client, error)
                    return True
                is_new = client.room != room
                if is_new:
                    leave_room(client)
                    with state_lock:
                        rooms[room].add(cid)
                        client.room = room
                doc = room_doc(room)
                if doc:
                    body = read_doc(room, doc)
                    success(client, 'Joined Room', doc, str(len(body)), body=body)
                else:
                    success(client, 'Joined Room')
            if is_new:
                print(f'방 입장: [{room}] {cid}')

        # 요청 LEAVE:[cid]:[room]\n → 방 퇴장
        elif method == 'LEAVE':
            t = parse(line, 2)
            error = 'Incorrect Format' if t is None else check_member(client, t[0], t[1])
            if error:
                fail(client, error)
            else:
                leave_room(client)
                print(f'방 퇴장: [{t[1]}] {t[0]}')
                success(client, 'Left Room')

        # 요청 DELROOM:[cid]:[room]\n → 방과 방의 문서를 삭제하고 참가자를 모두 내보낸다
        # (명세에 안내 메시지가 없으므로 다른 참가자는 다음 요청이 Not Found로 실패할 때 알게 된다)
        elif method == 'DELROOM':
            t = parse(line, 2)
            if t is None:
                fail(client, 'Incorrect Format')
                return True
            cid, room = t
            with room_lock(room):
                error = check_member(client, cid, room)
                if error:
                    fail(client, error)
                    return True
                shutil.rmtree(os.path.join(DOC_DIR, room))
                with state_lock:
                    for c in rooms.pop(room):
                        if c in clients:
                            clients[c].room = None
                success(client, 'Deleted Room')
            print(f'방 삭제: [{room}] by {cid}')

        # ======== 문서 ========
        # 요청 NEWDOC:[cid]:[room]:[doc]\n → SUCCESS:New Document:[size]\n + 본문, 다른 참가자에게는 UPDATE
        elif method == 'NEWDOC':
            t = parse(line, 3)
            if t is None:
                fail(client, 'Incorrect Format')
                return True
            cid, room, doc = t
            with room_lock(room):
                error = check_member(client, cid, room)
                if error is None and not doc:
                    error = 'Empty Document Name'
                if error is None and not valid_name(doc):
                    error = 'Incorrect Format'
                if error is None and room_doc(room) is not None:
                    error = 'Existing Document'      # 방마다 문서 1개
                if error:
                    fail(client, error)
                    return True
                open(doc_path(room, doc), 'wb').close()   # 빈 문서 생성
                body = read_doc(room, doc)
                success(client, 'New Document', str(len(body)), body=body)
                push_update(cid, room, doc, body)
            print(f'문서 생성: [{room}] {doc} by {cid}')

        # 요청 RENAME:[cid]:[room]:[doc]:[new]\n → 이름을 바꾸고 다른 참가자에게 새 이름으로 UPDATE
        elif method == 'RENAME':
            t = parse(line, 4)
            if t is None:
                fail(client, 'Incorrect Format')
                return True
            cid, room, doc, new = t
            with room_lock(room):
                error = check_doc(client, cid, room, doc)
                if error is None and not new:
                    error = 'Empty New Document Name'
                if error is None and not valid_name(new):
                    error = 'Incorrect Format'
                if error:
                    fail(client, error)
                    return True
                os.replace(doc_path(room, doc), doc_path(room, new))
                success(client, 'Rename Document')
                push_update(cid, room, new, read_doc(room, new))   # 다른 참가자는 새 이름의 문서를 latest에 저장
            print(f'문서 이름 변경: [{room}] {doc} -> {new} by {cid}')

        # ======== 채팅 ========
        # 요청 SEND:[cid]:[room]:[message]\n → 같은 방의 다른 참가자에게 MSG (message에는 ':' 허용)
        elif method == 'SEND':
            t = parse(line, 3, free_text=True)
            if t is None:
                fail(client, 'Incorrect Format')
                return True
            cid, room, message = t
            error = check_member(client, cid, room)
            if error is None and not message.strip():
                error = 'Empty Message'
            if error:
                fail(client, error)
                return True
            success(client, 'Sent Message')
            # push MSG:[cid]:[room]:[message]\n
            for m in members_of(room, exclude=cid):
                push_chat(m, SEP.join(('MSG', cid, room, message)), message)

        # 요청 WHISPER:[cid]:[room]:[to_cid]:[message]\n → 같은 방의 한 명에게 같은 형식으로 전달
        elif method == 'WHISPER':
            t = parse(line, 4, free_text=True)
            if t is None:
                fail(client, 'Incorrect Format')
                return True
            cid, room, to_cid, message = t
            error = check_member(client, cid, room)
            target = None
            if error is None and not to_cid:
                error = 'Empty To Client'
            if error is None:
                target = next((m for m in members_of(room) if m.cid == to_cid), None)
                if target is None:
                    error = 'Not Found To Client'
            if error is None and not message.strip():
                error = 'Empty Message'
            if error:
                fail(client, error)
                return True
            success(client, 'Sent Whisper')
            push_chat(target, SEP.join(('WHISPER', cid, room, to_cid, message)), message)

        # 요청 EASY:[cid]:[ON|OFF]\n → 해설 모드 켜기/끄기
        elif method == 'EASY':
            t = parse(line, 2)
            if t is None:
                fail(client, 'Incorrect Format')
                return True
            cid, mode = t
            error = check_client(client, cid)
            if error is None and not mode:
                error = 'Empty Mode'
            if error is None and mode not in ('ON', 'OFF'):
                error = 'Incorrect Mode'
            if error:
                fail(client, error)
                return True
            client.easy = mode == 'ON'
            success(client, 'Activated Easy Mode' if client.easy else 'Deactivated Easy Mode')

        else:
            # 정의되지 않은 메소드
            fail(client, 'Incorrect Format')

        return True

    except Exception as e:
        print('msg_proc 에러:', e)
        return False


# [역할] 연결이 끝난 클라이언트 정리: 방 퇴장 → 로그인 목록에서 제거 → 소켓 닫기
# [호출] client_com의 finally (정상 종료, 에러, 강제 종료 모두 실행됨)
def remove_client(client):
    leave_room(client)
    with state_lock:
        if client.cid is not None and clients.get(client.cid) is client:
            clients.pop(client.cid)
            print('Disconnected:', client.cid)
    try:
        client.sock.close()
    except OSError:
        pass


# [역할] 클라이언트 한 명을 전담하는 수신 스레드 (접속자 수만큼 동시에 실행됨)
# [인자] cs: accept로 받은 클라이언트 소켓
# [순서] 1. recv로 받은 바이트를 buf에 모은다  2. '\n'이 있으면 한 줄을 꺼낸다
#        3. EDIT이면 handle_edit, 나머지는 msg_proc으로 넘긴다
# [핵심] TCP는 메시지 경계가 없어 한 번의 recv에 반 줄이나 여러 줄이 올 수 있으므로 buf에 모아서 나눈다
def client_com(cs):
    client = Client(cs)
    buf = b''
    try:
        running = True
        while running:
            try:
                data = cs.recv(BUFSIZE)
            except Exception:
                print('클라이언트와 연결 종료(에러)')
                break
            if not data:
                print('클라이언트와 연결 종료')
                break

            buf += data
            while b'\n' in buf:                       # TCP 특징 반영: 완성된 줄을 하나씩 처리
                line, buf = buf.split(b'\n', 1)
                text = line.decode(ENC, errors='replace').rstrip('\r')

                if text.upper().startswith('EDIT' + SEP):   # 문서 본문이 따라오는 요청
                    try:
                        buf = handle_edit(client, buf, text)
                    except Exception as e:
                        print('문서 수신 중 연결 종료:', e)
                        running = False
                        break
                elif msg_proc(client, text) is False:
                    running = False
                    break
    finally:
        remove_client(client)                          # 어떤 이유로 끝나도 로그인과 방 정보를 정리한다


# [역할] 접속을 기다리다가, 접속할 때마다 client_com 스레드를 하나 만드는 스레드 (수업 예제와 같음)
# [인자] serverSocket: listen 중인 서버 소켓
def client_acpt(serverSocket):
    while True:
        try:
            cs, addr_info = serverSocket.accept()
        except OSError:
            print('accept 종료')
            return
        print('연결 수락: client 정보', addr_info)
        Thread(target=client_com, args=(cs,), daemon=True).start()


# [역할] 서버를 켤 때 clients.txt에서 회원가입한 ID를 읽어 accounts에 넣는다
def load_accounts():
    # 서버를 다시 켜도 회원가입한 ID를 유지
    if os.path.exists(ACCOUNT_FILE):
        with open(ACCOUNT_FILE, encoding=ENC) as f:
            accounts.update(l.strip() for l in f if l.strip())


# [역할] 서버를 켤 때 rooms 폴더를 보고 이전에 만든 방을 rooms에 다시 등록한다 (참가자는 없는 상태)
def load_rooms():
    # 서버를 다시 켜도 이전에 만든 방과 문서를 이어서 사용
    os.makedirs(DOC_DIR, exist_ok=True)
    for name in os.listdir(DOC_DIR):
        if os.path.isdir(os.path.join(DOC_DIR, name)) and valid_name(name):
            rooms[name] = set()
    if rooms:
        print('저장된 방:', ', '.join(sorted(rooms)))


# [프로그램 시작] 저장된 정보 읽기 → 소켓 생성/bind/listen → accept 스레드 시작 → Ctrl+C까지 대기 → 연결 모두 닫고 종료
# [핵심] accept 스레드는 daemon이라 메인 스레드가 끝나면 함께 끝난다. 그래서 메인 스레드는 input()으로 기다린다 (수업 예제와 같음)
if __name__ == '__main__':
    load_accounts()
    load_rooms()
    serverSocket = socket(AF_INET, SOCK_STREAM)
    serverSocket.setsockopt(SOL_SOCKET, SO_REUSEADDR, 1)
    serverSocket.bind(ADDR)
    serverSocket.listen(10)
    print(f'대기 중 (포트 {PORT}, 문서 저장 위치 {DOC_DIR})')
    print('Ctrl+C를 누르면 서버 종료')

    Thread(target=client_acpt, args=(serverSocket,), daemon=True).start()

    try:
        while True:
            input()          # 엔터는 무시하고 계속 대기 (수업 예제처럼 input()으로 기다림)
    except (KeyboardInterrupt, EOFError):   # Ctrl+C (Windows에서는 EOFError로 들어오기도 함)
        pass
    print('서버를 종료합니다.')

    with state_lock:
        all_clients = list(clients.values())
    for c in all_clients:
        try:
            c.sock.shutdown(SHUT_RDWR)
            c.sock.close()
        except OSError:
            pass
    serverSocket.close()
    print('종료')
