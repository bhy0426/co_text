# Co-Text 서버

from socket import *
from threading import Thread, Lock
import os
import re
import shutil

HOST = ''
PORT = 5000
BUFSIZE = 1024
ADDR = (HOST, PORT)
SEP = ':'           # 필드 구분 문자 (메소드:필드1:...:필드n\n)
ENC = 'utf-8'
BAD_CHARS = set('\\/:*?"<>|')   # 이름에 쓸 수 없는 문자
RESERVED = {'CON', 'PRN', 'AUX', 'NUL'} | {f'{d}{i}' for d in ('COM', 'LPT') for i in range(1, 10)}  # Windows 예약 이름
BASE = os.path.dirname(os.path.abspath(__file__))
DOC_DIR = os.path.join(BASE, 'rooms')
ACCOUNT_FILE = os.path.join(BASE, 'clients.txt')

# 해설 모드 전공 용어 사전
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


# 접속한 클라이언트 한 명의 정보
class Client:
    def __init__(self, sock):
        self.sock = sock
        self.lock = Lock()      # 송신 락: 메시지 하나를 한 덩어리로 보낸다
        self.cid = None         # 로그인한 ID
        self.room = None        # 들어가 있는 방
        self.easy = False       # 해설 모드


accounts = set()    # 회원가입한 cid
clients = {}        # {로그인한 cid: Client}
rooms = {}          # {방 제목: set(cid)}
room_locks = {}     # {방 제목: Lock}
state_lock = Lock() # accounts, clients, rooms, Client.room 보호


# ---------------- 전송 ----------------
# 모든 전송이 거치는 함수. 락으로 다른 스레드의 메시지와 섞이지 않게 한다
def send_raw(client, data):
    with client.lock:
        client.sock.sendall(data)


# 성공 응답: SUCCESS:[문구]:[필드...]\n + 본문
def success(client, *fields, body=b''):
    send_raw(client, (SEP.join(('SUCCESS',) + fields) + '\n').encode(ENC) + body)


# 실패 응답: FAIL:[문구]\n
def fail(client, phrase):
    send_raw(client, f'FAIL{SEP}{phrase}\n'.encode(ENC))


# 다른 클라이언트에게 push. 실패하면 그 연결만 끊고 요청한 사람의 처리는 계속한다
def push(client, data):
    try:
        send_raw(client, data)
    except OSError:
        try:
            client.sock.shutdown(SHUT_RDWR)
        except OSError:
            pass


# 같은 방의 다른 참가자에게 UPDATE:[cid]:[room]:[doc]:[size]\n + 본문 배포
def push_update(cid, room, doc, body):
    pkt = f'UPDATE{SEP}{cid}{SEP}{room}{SEP}{doc}{SEP}{len(body)}\n'.encode(ENC) + body
    for m in members_of(room, exclude=cid):
        push(m, pkt)


# MSG/WHISPER 전송. 상대가 해설 모드면 EXPLAIN 줄을 붙여 한 번에 보낸다 (중간에 다른 채팅이 끼지 않게)
def push_chat(target, line, message):
    lines = [line]
    if target.easy:
        lines += [f'EXPLAIN{SEP}{term}{SEP}{desc}' for term, desc in find_terms(message)]
    push(target, ('\n'.join(lines) + '\n').encode(ENC))


# 채팅에서 전공 용어 찾기: 영문은 단어 단위(ZIP 안의 IP 제외), 한글은 포함 여부
def find_terms(message):
    found = []
    for term, desc in TERMS.items():
        if term.isascii():
            hit = re.search(r'(?<![A-Za-z])' + re.escape(term) + r'(?![A-Za-z])', message, re.I)
        else:
            hit = term in message
        if hit:
            found.append((term, desc))
    return found


# ---------------- 방/문서 ----------------
# 방에 있는 Client 목록 (exclude: 뺄 cid)
def members_of(room, exclude=None):
    with state_lock:
        return [clients[c] for c in rooms.get(room, ()) if c != exclude and c in clients]


# 방마다 하나인 락. 같은 방의 작업을 순서대로 처리해 저장 순서와 배포 순서를 맞춘다
def room_lock(room):
    return room_locks.setdefault(room, Lock())


# 폴더/파일 이름으로 쓸 수 있는 이름인지 검사 (서버 시작 시 rooms 폴더를 읽을 때 사용)
def valid_name(name):
    return (0 < len(name) <= 50 and name == name.strip() and not name.endswith(('.', '.part'))
            and name.split('.')[0].upper() not in RESERVED
            and name.isprintable() and not (set(name) & BAD_CHARS))


# server/rooms/<방>/<문서>
def doc_path(room, doc):
    return os.path.join(DOC_DIR, room, doc)


# 방의 문서 이름 (방마다 1개, 없으면 None, 임시 파일 .part 제외)
def room_doc(room):
    folder = os.path.join(DOC_DIR, room)
    docs = sorted(n for n in os.listdir(folder)
                  if os.path.isfile(os.path.join(folder, n)) and not n.endswith('.part'))
    return docs[0] if docs else None


# 문서를 바이트로 읽기 (size가 바이트 수이므로)
def read_doc(room, doc):
    with open(doc_path(room, doc), 'rb') as f:
        return f.read()


# 현재 방에서 나간다 (LEAVE, 다른 방으로 이동, 연결 종료 시)
def leave_room(client):
    with state_lock:
        room = client.room
        if room is None:
            return
        client.room = None
        if room in rooms:
            rooms[room].discard(client.cid)


# ---------------- 요청 검사: 문제가 있으면 FAIL 문구, 없으면 None ----------------
# cid가 이 연결로 로그인한 ID인지 (다른 사람 cid로 보내는 것을 막는다)
def check_client(client, cid):
    if not cid:
        return 'Empty Client'
    if client.cid != cid:
        return 'Unregistered Client'
    return None


# 방 제목이 있고 실제로 있는 방인지
def check_room(room):
    if not room:
        return 'Empty Room Name'
    if room not in rooms:
        return 'Not Found Room Name'
    return None


# 요청한 클라이언트가 그 방에 들어와 있는지
def check_member(client, cid, room):
    if not cid:
        return 'Empty Client'
    error = check_room(room)
    if error:
        return error
    if client.cid != cid or client.room != room:
        return 'Not Found Client'
    return None


# check_member + 문서 이름 검사 (EDIT, RENAME)
def check_doc(client, cid, room, doc):
    error = check_member(client, cid, room)
    if error:
        return error
    if not doc:
        return 'Empty Document Name'
    if doc != room_doc(room):
        return 'Not Found Document Name'
    return None


# 메소드를 떼고 필드 count개로 나눈다. 개수가 틀리면 None (free_text: 마지막 필드에 ':' 허용)
# 예) parse('SEND:kim:팀플:회의: 3시', 3, True) → ['kim', '팀플', '회의: 3시']
def parse(line, count, free_text=False):
    t = line.split(SEP, count)[1:]
    if len(t) != count or (not free_text and SEP in t[-1]):
        return None
    return t


# ---------------- EDIT (헤더 + 문서 본문) ----------------
# EDIT 처리: size 바이트 본문을 받아 저장하고 배포한다. 본문 뒤에 남은 바이트를 반환
# 실패할 요청도 본문은 끝까지 읽어 버린다. size가 숫자가 아니면 본문 끝을 알 수 없어 연결을 끊는다
def handle_edit(client, buf, header):
    # 요청 EDIT:[cid]:[room]:[doc]:[size]\n + 본문
    t = parse(header, 4)
    if t is None:
        fail(client, 'Incorrect Format')
        raise ConnectionError('잘못된 EDIT 헤더')
    cid, room, doc, size_text = t
    if not size_text:
        fail(client, check_doc(client, cid, room, doc) or 'Empty Size')
        return buf
    if not (size_text.isascii() and size_text.isdecimal()):
        fail(client, 'Incorrect Format')
        raise ConnectionError('잘못된 EDIT 크기')
    size = int(size_text)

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
    with room_lock(room):
        error = check_doc(client, cid, room, doc)
        if error:
            fail(client, error)
            return buf
        path = doc_path(room, doc)
        with open(path + '.part', 'wb') as f:     # 임시 파일에 다 쓴 뒤 교체
            f.write(body)
        os.replace(path + '.part', path)
        success(client, 'Edited Document')
        push_update(cid, room, doc, body)
    print(f'문서 수정: [{room}] {doc} {size} bytes by {cid}')
    return buf


# ---------------- 텍스트 요청 ----------------
# 요청 한 줄 처리: 필드 분리 → 검사 → FAIL 또는 처리 → SUCCESS → push
# False를 반환하면 연결을 끊는다 (EDIT는 handle_edit에서 처리)
def msg_proc(client, line):
    if not line:
        return True
    method = line.split(SEP, 1)[0].upper()

    try:
        # ======== 계정 ========
        # REG:[cid]\n → 회원가입
        if method == 'REG':
            t = parse(line, 1)
            if t is None:
                fail(client, 'Incorrect Format')
                return True
            cid = t[0]
            if not cid:
                fail(client, 'Empty Client')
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

        # LOG:[cid]\n → 로그인, 소켓을 clients에 등록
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
        # ROOMS:[cid]\n → SUCCESS:Request Rooms:[room1]:[room2]:...\n
        elif method == 'ROOMS':
            t = parse(line, 1)
            error = 'Incorrect Format' if t is None else check_client(client, t[0])
            if error:
                fail(client, error)
            else:
                with state_lock:
                    names = sorted(rooms)
                success(client, 'Request Rooms', *names)

        # NEWROOM:[cid]:[room]\n → 방 생성, 만든 사람은 자동 입장
        elif method == 'NEWROOM':
            t = parse(line, 2)
            if t is None:
                fail(client, 'Incorrect Format')
                return True
            cid, room = t
            error = check_client(client, cid)
            if error is None and not room:
                error = 'Empty Room Name'
            if error:
                fail(client, error)
                return True
            with room_lock(room):
                with state_lock:             # Windows 폴더는 대소문자를 구분하지 않음
                    exists = any(r.lower() == room.lower() for r in rooms)
                    if not exists:
                        os.makedirs(os.path.join(DOC_DIR, room), exist_ok=True)
                        rooms[room] = set()
                if exists:
                    fail(client, 'Existing Room Name')
                    return True
                leave_room(client)
                with state_lock:
                    rooms[room].add(cid)
                    client.room = room
                success(client, 'New Room')
            print(f'방 생성: [{room}] by {cid}')

        # JOIN:[cid]:[room]\n → 문서가 있으면 SUCCESS:Joined Room:[doc]:[size]\n + 본문
        elif method == 'JOIN':
            t = parse(line, 2)
            if t is None:
                fail(client, 'Incorrect Format')
                return True
            cid, room = t
            with room_lock(room):            # 입장하는 동안 문서가 바뀌지 않게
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

        # LEAVE:[cid]:[room]\n → 방 퇴장
        elif method == 'LEAVE':
            t = parse(line, 2)
            error = 'Incorrect Format' if t is None else check_member(client, t[0], t[1])
            if error:
                fail(client, error)
            else:
                leave_room(client)
                print(f'방 퇴장: [{t[1]}] {t[0]}')
                success(client, 'Left Room')

        # DELROOM:[cid]:[room]\n → 방과 문서 삭제, 참가자 모두 퇴장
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
        # NEWDOC:[cid]:[room]:[doc]\n → SUCCESS:New Document:[size]\n + 본문, 다른 참가자에게 UPDATE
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
                if error is None and room_doc(room) is not None:
                    error = 'Existing Document'      # 방마다 문서 1개
                if error:
                    fail(client, error)
                    return True
                open(doc_path(room, doc), 'wb').close()
                body = read_doc(room, doc)
                success(client, 'New Document', str(len(body)), body=body)
                push_update(cid, room, doc, body)
            print(f'문서 생성: [{room}] {doc} by {cid}')

        # RENAME:[cid]:[room]:[doc]:[new]\n → 이름 변경, 다른 참가자에게 새 이름으로 UPDATE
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
                if error:
                    fail(client, error)
                    return True
                os.replace(doc_path(room, doc), doc_path(room, new))
                success(client, 'Rename Document')
                push_update(cid, room, new, read_doc(room, new))
            print(f'문서 이름 변경: [{room}] {doc} -> {new} by {cid}')

        # ======== 채팅 ========
        # SEND:[cid]:[room]:[message]\n → 다른 참가자에게 MSG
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
            for m in members_of(room, exclude=cid):
                push_chat(m, SEP.join(('MSG', cid, room, message)), message)

        # WHISPER:[cid]:[room]:[to_cid]:[message]\n → 같은 방의 한 명에게 전달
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

        # EASY:[cid]:[ON|OFF]\n → 해설 모드 켜기/끄기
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
            fail(client, 'Incorrect Format')   # 없는 메소드

        return True

    except Exception as e:
        print('msg_proc 에러:', e)
        return False


# 연결 종료 정리: 방 퇴장 → 로그아웃 → 소켓 닫기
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


# 클라이언트 한 명을 전담하는 스레드
# TCP는 메시지 경계가 없으므로 받은 바이트를 buf에 모아 '\n' 단위로 나눠 처리한다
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
            while b'\n' in buf:
                line, buf = buf.split(b'\n', 1)
                text = line.decode(ENC, errors='replace').rstrip('\r')

                if text.upper().startswith('EDIT' + SEP):   # 본문이 따라오는 요청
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
        remove_client(client)


# 접속할 때마다 client_com 스레드를 하나 만든다
def client_acpt(serverSocket):
    while True:
        try:
            cs, addr_info = serverSocket.accept()
        except OSError:
            print('accept 종료')
            return
        print('연결 수락: client 정보', addr_info)
        Thread(target=client_com, args=(cs,), daemon=True).start()


# 서버 시작 시 clients.txt에서 가입한 ID 불러오기
def load_accounts():
    if os.path.exists(ACCOUNT_FILE):
        with open(ACCOUNT_FILE, encoding=ENC) as f:
            accounts.update(l.strip() for l in f if l.strip())


# 서버 시작 시 rooms 폴더의 방 다시 등록 (참가자는 없음)
def load_rooms():
    os.makedirs(DOC_DIR, exist_ok=True)
    for name in os.listdir(DOC_DIR):
        if os.path.isdir(os.path.join(DOC_DIR, name)) and valid_name(name):
            rooms[name] = set()
    if rooms:
        print('저장된 방:', ', '.join(sorted(rooms)))


# 저장된 정보 읽기 → bind/listen → accept 스레드 시작 → Ctrl+C까지 대기 → 연결 모두 닫기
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
            input()          # accept 스레드가 daemon이라 메인 스레드는 input()으로 대기
    except (KeyboardInterrupt, EOFError):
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
