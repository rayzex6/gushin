# admin.py
import concurrent.futures
import datetime
import json
import math
import re
import shutil
import sys
import threading
import time
import zipfile
from pathlib import Path
import requests

from PySide6.QtCore import (
    QAbstractAnimation,
    QDate, QDateTime, QEasingCurve, QEvent, QObject, QPoint, QPointF,
    QPropertyAnimation, QRunnable, QRectF, QSettings, QSize, QThreadPool,
    QTime, Qt, QTimer, QUrl, Signal,
)
from PySide6.QtGui import (
    QBrush, QColor, QDesktopServices, QImage, QPainter, QPainterPath,
    QPen, QPixmap, QRadialGradient, QPainterPathStroker,
)
from PySide6.QtWidgets import (
    QApplication, QComboBox, QDateTimeEdit, QDialog, QFileDialog, QFrame,
    QGraphicsDropShadowEffect, QGraphicsOpacityEffect, QHBoxLayout, QLabel,
    QLineEdit, QMainWindow, QPlainTextEdit, QPushButton, QScrollArea,
    QStackedWidget, QVBoxLayout, QWidget,
)

try:
    from PySide6.QtPdf import QPdfDocument
    from PySide6.QtPdfWidgets import QPdfView

    HAS_PDF = True
except Exception:
    HAS_PDF = False

# ============================================================
#  СЕРВЕРЫ — пробуем по очереди, пока один не ответит
# ============================================================
SERVER_URLS = [
    "http://192.168.1.13:8000",  # основной ПК
    "http://192.168.1.16:8000",  # запасной ПК
    "http://127.0.0.1:8000",  # если админка запущена на том же ПК, что и сервер
]

_active_server = None
_server_checked_at = 0.0
SERVER_CHECK_TTL = 20.0  # сек: не проверяем сервер при каждом запросе
_server_lock = threading.Lock()


def _remembered_server():
    """Адрес сервера, который работал в прошлый запуск (без сети)."""
    try:
        val = QSettings("StudyMaterials", "Admin").value("last_server", "")
        return val or None
    except Exception:
        return None


def _remember_server(url):
    try:
        QSettings("StudyMaterials", "Admin").setValue("last_server", url or "")
    except Exception:
        pass


def _probe_parallel(urls):
    """Проверяет адреса параллельно и возвращает первый ответивший."""
    if not urls:
        return None

    def check(url):
        try:
            r = requests.get(f"{url}/api/groups", timeout=1.2)
            return url if r.ok else None
        except Exception:
            return None

    ex = concurrent.futures.ThreadPoolExecutor(max_workers=len(urls))
    futures = [ex.submit(check, u) for u in urls]
    try:
        for fut in concurrent.futures.as_completed(futures):
            res = fut.result()
            if res:
                return res
        return None
    finally:
        ex.shutdown(wait=False, cancel_futures=True)


def get_server(force=False):
    """Возвращает рабочий адрес сервера или None.

    Результат кэшируется на SERVER_CHECK_TTL секунд. Сначала мгновенно
    пробуем запомненный сервер, затем проверяем все адреса параллельно —
    так задержка не складывается из таймаутов каждого адреса по очереди.
    """
    global _active_server, _server_checked_at
    now = time.monotonic()
    with _server_lock:
        if not force and now - _server_checked_at < SERVER_CHECK_TTL:
            return _active_server
        _server_checked_at = now

    remembered = None if force else _remembered_server()
    if remembered:
        try:
            r = requests.get(f"{remembered}/api/groups", timeout=0.8)
            if r.ok:
                with _server_lock:
                    _active_server = remembered
                    _server_checked_at = time.monotonic()
                return remembered
        except Exception:
            pass

    candidates = [u for u in SERVER_URLS if u != remembered]
    found = _probe_parallel(candidates)
    with _server_lock:
        _active_server = found
        _server_checked_at = time.monotonic()
    if found:
        _remember_server(found)
    return found


def get_server_cached():
    """Текущий адрес сервера без сетевых проверок — не блокирует UI."""
    with _server_lock:
        return _active_server


IMAGE_EXT = {"png", "jpg", "jpeg", "bmp", "gif", "webp", "tif", "tiff"}
TEXT_EXT = {"txt", "md", "py", "json", "xml", "csv", "log", "ini", "yml", "yaml", "html", "css", "js"}

CACHE_DIR = Path.home() / ".study_materials_cache"
CACHE_DIR.mkdir(exist_ok=True)


def _cache_path(server: str, file_id: int, ext: str) -> Path:
    """Кэш с привязкой к серверу, чтобы не путать file_id с разных ПК."""
    tag = server.replace("://", "_").replace(":", "_").replace("/", "_")
    return CACHE_DIR / f"{tag}_{file_id}{ext}"


def api_get(path: str, timeout: float = 6.0):
    server = get_server()
    if not server:
        return None
    try:
        r = requests.get(f"{server}{path}", timeout=timeout)
        r.raise_for_status()
        return r.json()
    except requests.exceptions.ConnectionError:
        # сервер отвалился — заставим get_server() выбрать заново
        global _active_server, _server_checked_at
        with _server_lock:
            _active_server = None
            _server_checked_at = 0.0
        return None
    except Exception:
        # таймаут/битый JSON на одном запросе не должен сбрасывать сервер
        return None


def download_file(file_id: int, original_name: str) -> Path:
    server = get_server()
    if not server:
        raise RuntimeError("Нет доступных серверов")
    ext = Path(original_name).suffix.lower()
    dest = _cache_path(server, file_id, ext)
    if dest.is_file() and dest.stat().st_size > 0:
        return dest
    r = requests.get(f"{server}/api/files/{file_id}", stream=True, timeout=60)
    r.raise_for_status()
    with dest.open("wb") as fh:
        for chunk in r.iter_content(65536):
            fh.write(chunk)
    return dest


# ============================================================
#  Фоновая работа: вся сеть выполняется в потоках пула,
#  а результаты возвращаются в поток UI через сигналы.
#  Поэтому интерфейс не «фризит» ни при переключении, ни при загрузке.
# ============================================================
_pool = QThreadPool.globalInstance()


class _TaskSignals(QObject):
    done = Signal(object, object)  # (token, result)


class _Task(QRunnable):
    """Выполняет fn(*args) в фоновом потоке пула."""

    def __init__(self, fn, token, args):
        super().__init__()
        self._fn = fn
        self._token = token
        self._args = args
        self.signals = _TaskSignals()

    def run(self):
        try:
            result = self._fn(*self._args)
        except Exception:
            result = None
        self.signals.done.emit(self._token, result)


class _Dispatcher(QObject):
    """Живёт в потоке UI: принимает сигналы от задач и вызывает колбэки."""

    def __init__(self):
        super().__init__()
        self._next = 0
        self._callbacks = {}

    def submit(self, fn, on_done, *args):
        self._next += 1
        token = self._next
        task = _Task(fn, token, args)
        task.signals.done.connect(self._on_done)
        self._callbacks[token] = on_done
        _pool.start(task)
        return token

    def _on_done(self, token, result):
        cb = self._callbacks.pop(token, None)
        if cb is not None:
            cb(result)


_dispatcher = _Dispatcher()


def run_async(fn, on_done, *args):
    """Запускает fn(*args) в фоне; on_done(result) вызывается в потоке UI."""
    return _dispatcher.submit(fn, on_done, *args)


# ============================================================
#  Плавность: прокрутка, загрузка, нажатия
# ============================================================
class SmoothScrollArea(QScrollArea):
    """QScrollArea с плавной прокруткой колесом мыши.

    Колёсико анимируется (~220 мс, OutCubic) — накапливаем целевую
    позицию, поэтому несколько «щелчков» подряд не рвут анимацию.
    Тачпад/пиксельные дельты идут напрямую: там уже сплошной поток
    мелких событий, дополнительное сглаживание только добавит лага.
    """

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setWidgetResizable(True)
        self.setFrameShape(QFrame.NoFrame)
        self._anim = None
        self._target = 0

    def wheelEvent(self, ev):
        bar = self.verticalScrollBar()
        if bar.maximum() <= 0:
            super().wheelEvent(ev)
            return

        pixel = ev.pixelDelta().y()
        if pixel != 0:
            # трекпад: поток уже плавный — применяем сразу
            bar.setValue(bar.value() - pixel)
            ev.accept()
            return

        dy = ev.angleDelta().y()
        if dy == 0:
            super().wheelEvent(ev)
            return

        running = (self._anim is not None
                   and self._anim.state() == QAbstractAnimation.Running)
        base = self._target if running else bar.value()
        target = max(bar.minimum(), min(bar.maximum(), base - dy))
        self._target = target

        if self._anim is None:
            self._anim = QPropertyAnimation(bar, b"value", self)
            self._anim.setDuration(220)
            self._anim.setEasingCurve(QEasingCurve.OutCubic)
        self._anim.stop()
        self._anim.setStartValue(bar.value())
        self._anim.setEndValue(target)
        self._anim.start()
        ev.accept()


class LoadingSpinner(QWidget):
    """Тонкое кольцо с бегущей дугой. Таймер стоит 16 мс (~60 fps),
    но крутится только пока виджет видим — лишнего CPU нет."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setFixedSize(26, 26)
        self._angle = 0
        self._timer = QTimer(self)
        self._timer.setInterval(16)
        self._timer.timeout.connect(self._tick)

    def _tick(self):
        self._angle = (self._angle + 7) % 360
        self.update()

    def showEvent(self, e):
        self._timer.start()
        super().showEvent(e)

    def hideEvent(self, e):
        self._timer.stop()
        super().hideEvent(e)

    def paintEvent(self, _):
        p = QPainter(self)
        p.setRenderHint(QPainter.Antialiasing, True)
        w, h = self.width(), self.height()
        rect = QRectF(3, 3, w - 6, h - 6)
        base_pen = QPen(QColor(10, 132, 255, 55), 2.4)
        base_pen.setCapStyle(Qt.RoundCap)
        p.setPen(base_pen)
        p.drawArc(rect, 0, 360 * 16)
        hot_pen = QPen(QColor(10, 132, 255, 235), 2.4)
        hot_pen.setCapStyle(Qt.RoundCap)
        p.setPen(hot_pen)
        p.drawArc(rect, int(self._angle * 16), int(100 * 16))
        p.end()


def make_loading_row(text="Загрузка…"):
    """Спиннер + подпись — единый виджет для плейсхолдеров."""
    w = QWidget()
    lay = QHBoxLayout(w)
    lay.setContentsMargins(16, 20, 16, 20)
    lay.setSpacing(12)
    lay.addWidget(LoadingSpinner(w))
    lab = QLabel(text)
    lab.setObjectName("Empty")
    lay.addWidget(lab)
    lay.addStretch(1)
    return w


class ButtonPressAnimator(QObject):
    """Глобально вешает на каждую QPushButton мягкое «нажатие».

    Берём opacity-pulse (0.65 → 1.0, 130 мс): визуально дёшево, не
    меняет layout, работает поверх QSS :pressed/:hover. Кнопки с уже
    установленным QGraphicsEffect и с property noPressAnim — пропускаем.
    """

    def __init__(self, app):
        super().__init__(app)
        self._anims = {}
        app.installEventFilter(self)

    def eventFilter(self, obj, ev):
        if ev.type() != QEvent.MouseButtonPress:
            return False
        if not isinstance(obj, QPushButton):
            return False
        try:
            if obj.property("noPressAnim") or obj.graphicsEffect() is not None:
                return False
            eff = QGraphicsOpacityEffect(obj)
            obj.setGraphicsEffect(eff)
            anim = QPropertyAnimation(eff, b"opacity", obj)
            anim.setDuration(130)
            anim.setStartValue(0.65)
            anim.setEndValue(1.0)
            anim.setEasingCurve(QEasingCurve.OutCubic)
            key = id(obj)
            self._anims[key] = anim

            def done():
                try:
                    obj.setGraphicsEffect(None)
                except Exception:
                    pass
                self._anims.pop(key, None)

            anim.finished.connect(done)
            anim.start(QAbstractAnimation.DeleteWhenStopped)
        except Exception:
            pass
        return False


def format_size(num) -> str:
    num = float(num or 0)
    if num < 1024: return f"{int(num)} Б"
    num /= 1024
    if num < 1024: return f"{num:.1f} КБ"
    num /= 1024
    if num < 1024: return f"{num:.1f} МБ"
    return f"{num / 1024:.2f} ГБ"


def parse_dt(text: str):
    try:
        return datetime.datetime.strptime(text, "%Y-%m-%d %H:%M:%S")
    except Exception:
        return None


def human_dt(text: str) -> str:
    dt = parse_dt(text or "")
    if dt is None: return text or "—"
    now = datetime.datetime.now()
    if dt.date() == now.date(): return f"Сегодня, {dt.strftime('%H:%M')}"
    if (now.date() - dt.date()).days == 1: return f"Вчера, {dt.strftime('%H:%M')}"
    return dt.strftime("%d.%m.%Y %H:%M")


def plural(n: int, one: str, few: str, many: str) -> str:
    n = abs(int(n)) % 100
    if 11 <= n <= 19: return many
    n %= 10
    if n == 1: return one
    if 2 <= n <= 4: return few
    return many


def practice_label(num) -> str:
    try:
        n = int(num or 0)
    except (TypeError, ValueError):
        n = 0
    return f"Практика {n}" if n > 0 else "Без практики"


def clear_layout(layout) -> None:
    while layout.count():
        item = layout.takeAt(0)
        if item is None: continue
        w = item.widget()
        if w is not None:
            w.setParent(None);
            w.deleteLater()
        else:
            sub = item.layout()
            if sub is not None: clear_layout(sub)


def fade_in(widget: QWidget) -> None:
    """Плавное появление страницы."""
    try:
        eff = QGraphicsOpacityEffect(widget)
        widget.setGraphicsEffect(eff)
        anim = QPropertyAnimation(eff, b"opacity", widget)
        anim.setDuration(140)
        anim.setStartValue(0.55)
        anim.setEndValue(1.0)
        anim.setEasingCurve(QEasingCurve.OutCubic)
        anim.finished.connect(lambda: QTimer.singleShot(0, lambda: widget.setGraphicsEffect(None)))
        anim.start(QPropertyAnimation.DeleteWhenStopped)
    except Exception:
        pass


# ============================================================
#  КНОПКИ УПРАВЛЕНИЯ ОКНОМ (В СТИЛЕ WINDOWS) И ВЕКТОРНЫЕ ИКОНКИ
# ============================================================
class WinBtn(QPushButton):
    """Кнопка управления окном с кастомной отрисовкой иконки (Windows style)."""

    def __init__(self, btn_type, parent=None):
        super().__init__(parent)
        self.btn_type = btn_type
        self.setFixedSize(46, 32)
        self.setFocusPolicy(Qt.NoFocus)
        self.setCursor(Qt.ArrowCursor)
        self.setProperty("noPressAnim", True)
        self.is_dark = True
        self.setProperty("btn_type", btn_type)

    def set_dark(self, dark):
        self.is_dark = dark
        self.setProperty("light", not dark)
        self.style().unpolish(self)
        self.style().polish(self)
        self.update()

    def paintEvent(self, event):
        super().paintEvent(event)
        p = QPainter(self)
        p.setRenderHint(QPainter.Antialiasing)

        if self.btn_type == 'close':
            pen_color = QColor(255, 255, 255) if self.is_dark or self.underMouse() else QColor(0, 0, 0)
        else:
            pen_color = QColor(255, 255, 255) if self.is_dark else QColor(0, 0, 0)

        p.setPen(QPen(pen_color, 1.2))

        cx = self.width() / 2.0
        cy = self.height() / 2.0

        if self.btn_type == 'min':
            p.drawLine(int(cx - 5), int(cy), int(cx + 5), int(cy))
        elif self.btn_type == 'max':
            if self.window().isMaximized():
                p.drawRect(int(cx - 5), int(cy - 3), 8, 8)
                p.drawLine(int(cx - 3), int(cy - 5), int(cx + 5), int(cy - 5))
                p.drawLine(int(cx + 5), int(cy - 5), int(cx + 5), int(cy + 3))
                p.drawLine(int(cx + 5), int(cy + 3), int(cx - 3), int(cy + 3))
                p.drawLine(int(cx - 3), int(cy + 3), int(cx - 3), int(cy - 5))
            else:
                p.drawRect(int(cx - 5), int(cy - 5), 10, 10)
        elif self.btn_type == 'close':
            p.drawLine(int(cx - 5), int(cy - 5), int(cx + 5), int(cy + 5))
            p.drawLine(int(cx + 5), int(cy - 5), int(cx - 5), int(cy + 5))
        p.end()


class VectorIconButton(QPushButton):
    """Кнопка с кастомной векторной иконкой (обновление, тема)."""

    def __init__(self, icon_type, parent=None):
        super().__init__(parent)
        self.icon_type = icon_type
        self.setObjectName("ThemeButton")
        self.setFixedSize(28, 28)
        self.setCursor(Qt.PointingHandCursor)
        self.setProperty("noPressAnim", True)
        self.is_dark = True

    def set_dark(self, dark):
        self.is_dark = dark
        self.update()

    def set_icon_type(self, icon_type):
        self.icon_type = icon_type
        self.update()

    def paintEvent(self, event):
        # Сначала рисуем фон (из QSS: hover, нажатия)
        super().paintEvent(event)

        p = QPainter(self)
        p.setRenderHint(QPainter.Antialiasing)

        color = QColor(255, 255, 255) if self.is_dark else QColor(0, 0, 0)
        color.setAlpha(220)

        pen = QPen(color, 1.6)
        pen.setCapStyle(Qt.RoundCap)
        pen.setJoinStyle(Qt.RoundJoin)
        p.setPen(pen)

        cx = self.width() / 2.0
        cy = self.height() / 2.0

        if self.icon_type == "refresh":
            # Круговая стрелка
            p.drawArc(QRectF(cx - 5, cy - 5, 10, 10), 45 * 16, -270 * 16)
            # Наконечник стрелки
            p.drawLine(QPointF(cx + 3.5, cy - 3.5), QPointF(cx + 6.5, cy - 2))
            p.drawLine(QPointF(cx + 3.5, cy - 3.5), QPointF(cx + 2, cy - 6.5))

        elif self.icon_type == "moon":
            # Луна (полумесяц)
            outer = QPainterPath()
            outer.addEllipse(QPointF(cx, cy), 5.5, 5.5)
            inner = QPainterPath()
            inner.addEllipse(QPointF(cx + 2.5, cy - 2), 4.5, 4.5)

            stroker = QPainterPathStroker()
            stroker.setWidth(1.6)
            stroker.setJoinStyle(Qt.RoundJoin)
            crescent = outer.subtracted(inner)
            p.drawPath(stroker.createStroke(crescent))

        elif self.icon_type == "sun":
            # Солнце
            p.setBrush(Qt.NoBrush)
            p.drawEllipse(QPointF(cx, cy), 3.5, 3.5)
            for angle in range(0, 360, 45):
                rad = math.radians(angle)
                x1 = cx + 6 * math.cos(rad)
                y1 = cy - 6 * math.sin(rad)
                x2 = cx + 8.5 * math.cos(rad)
                y2 = cy - 8.5 * math.sin(rad)
                p.drawLine(QPointF(x1, y1), QPointF(x2, y2))
        p.end()


class WindowControls(QWidget):
    """Группа кнопок управления окном в правом верхнем углу (Windows style)."""

    def __init__(self, win):
        super().__init__(win)
        self.win = win
        lay = QHBoxLayout(self)
        lay.setContentsMargins(0, 0, 0, 0)
        lay.setSpacing(0)

        self.btn_min = WinBtn('min')
        self.btn_max = WinBtn('max')
        self.btn_close = WinBtn('close')

        lay.addWidget(self.btn_min)
        lay.addWidget(self.btn_max)
        lay.addWidget(self.btn_close)

        self.btn_min.clicked.connect(win.showMinimized)
        self.btn_max.clicked.connect(self._toggle_max)
        self.btn_close.clicked.connect(win.close)

        win.installEventFilter(self)

    def _toggle_max(self):
        if self.win.isMaximized():
            self.win.showNormal()
        else:
            self.win.showMaximized()

    def eventFilter(self, obj, ev):
        if obj is self.win and ev.type() == QEvent.WindowStateChange:
            self.btn_max.update()
        return super().eventFilter(obj, ev)

    def set_dark(self, dark):
        self.btn_min.set_dark(dark)
        self.btn_max.set_dark(dark)
        self.btn_close.set_dark(dark)


class TitleBar(QFrame):
    """Панель заголовка: перетаскивание окна и двойной клик по заголовку."""

    def __init__(self, win):
        super().__init__(win)
        self.win = win
        self._drag = None
        self.setObjectName("Toolbar")

    def mousePressEvent(self, e):
        if e.button() == Qt.LeftButton:
            self._drag = e.globalPosition().toPoint() - self.win.geometry().topLeft()
        super().mousePressEvent(e)

    def mouseMoveEvent(self, e):
        if self._drag is None or not (e.buttons() & Qt.LeftButton):
            return super().mouseMoveEvent(e)
        gpos = e.globalPosition().toPoint()
        if self.win.isMaximized():
            self.win.showNormal()
            self._drag = QPoint(self.win.width() // 2, 22)
        self.win.move(gpos - self._drag)
        return super().mouseMoveEvent(e)

    def mouseReleaseEvent(self, e):
        self._drag = None
        super().mouseReleaseEvent(e)

    def mouseDoubleClickEvent(self, e):
        if e.button() == Qt.LeftButton:
            if self.win.isMaximized():
                self.win.showNormal()
            else:
                self.win.showMaximized()
        super().mouseDoubleClickEvent(e)


class FramelessResizer(QObject):
    """Изменение размера безрамочного окна за края и углы."""

    MARGIN = 6

    def __init__(self, win):
        super().__init__(win)
        self.win = win
        self._edge = 0
        self._resizing = False
        self._start_geo = None
        self._start_pos = None
        app = QApplication.instance()
        if app is not None:
            app.installEventFilter(self)

    def _edges(self, gpos) -> int:
        g = self.win.geometry()
        if not g.adjusted(-self.MARGIN, -self.MARGIN, self.MARGIN, self.MARGIN).contains(gpos):
            return 0
        edge = 0
        if gpos.x() - g.left() <= self.MARGIN: edge |= 1  # лево
        if g.right() - gpos.x() <= self.MARGIN: edge |= 2  # право
        if gpos.y() - g.top() <= self.MARGIN: edge |= 4  # верх
        if g.bottom() - gpos.y() <= self.MARGIN: edge |= 8  # низ
        return edge

    @staticmethod
    def _cursor(edge):
        if edge in (5, 10): return Qt.SizeFDiagCursor
        if edge in (6, 9): return Qt.SizeBDiagCursor
        if edge in (1, 2): return Qt.SizeHorCursor
        if edge in (4, 8): return Qt.SizeVerCursor
        return None

    def _do_resize(self, gpos):
        g0, p0 = self._start_geo, self._start_pos
        dx, dy = gpos.x() - p0.x(), gpos.y() - p0.y()
        left, top, right, bottom = g0.left(), g0.top(), g0.right(), g0.bottom()
        min_w = max(self.win.minimumWidth(), 320)
        min_h = max(self.win.minimumHeight(), 240)
        if self._edge & 1: left = min(left + dx, right - min_w)
        if self._edge & 2: right = max(right + dx, left + min_w)
        if self._edge & 4: top = min(top + dy, bottom - min_h)
        if self._edge & 8: bottom = max(bottom + dy, top + min_h)
        self.win.setGeometry(left, top, right - left + 1, bottom - top + 1)

    def eventFilter(self, obj, ev):
        etype = ev.type()
        if etype not in (QEvent.MouseMove, QEvent.MouseButtonPress, QEvent.MouseButtonRelease):
            return False
        try:
            if not isinstance(obj, QWidget) or obj.window() is not self.win:
                return False
            if not self.win.isVisible():
                return False
            if self.win.isMaximized() or self.win.isFullScreen():
                if self._edge:
                    self._edge = 0
                    QApplication.restoreOverrideCursor()
                return False
            if etype == QEvent.MouseMove:
                gpos = ev.globalPosition().toPoint()
                if self._resizing:
                    self._do_resize(gpos)
                    return True
                if QApplication.activeWindow() is not self.win:
                    return False
                edge = self._edges(gpos)
                if edge != self._edge:
                    self._edge = edge
                    QApplication.restoreOverrideCursor()
                    cur = self._cursor(edge)
                    if cur is not None:
                        QApplication.setOverrideCursor(cur)
                return False
            if etype == QEvent.MouseButtonPress and ev.button() == Qt.LeftButton:
                edge = self._edges(ev.globalPosition().toPoint())
                if edge:
                    self._resizing = True
                    self._edge = edge
                    self._start_geo = self.win.geometry()
                    self._start_pos = ev.globalPosition().toPoint()
                    return True
            if etype == QEvent.MouseButtonRelease and self._resizing:
                self._resizing = False
                self._edge = 0
                QApplication.restoreOverrideCursor()
                return True
        except Exception:
            return False
        return False


class AuroraBackground(QWidget):
    """Анимированный фон: мягкие переливающиеся цветные пятна."""

    DOWNSCALE = 3

    BLOBS_DARK = ()
    BLOBS_LIGHT = ()

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setAttribute(Qt.WA_TransparentForMouseEvents, True)
        self.setAttribute(Qt.WA_NoSystemBackground, True)
        self._dark = True
        self._rounded = True
        self._t = 0.0
        self._dt = 0.09
        self._buf = None
        self._base = None
        self._timer = QTimer(self)
        self._timer.setInterval(90)
        self._timer.timeout.connect(self._tick)
        self._timer.start()
        if parent is not None:
            parent.installEventFilter(self)

    def eventFilter(self, obj, event):
        if obj is self.parentWidget():
            et = event.type()
            if et == QEvent.Resize:
                self.setGeometry(obj.rect())
                self._base = None
            elif et in (QEvent.WindowStateChange, QEvent.Hide, QEvent.Show):
                self._base = None
        return False

    def set_dark(self, dark: bool) -> None:
        if self._dark != dark:
            self._dark = dark
            self._base = None
            self.update()

    def set_rounded(self, rounded: bool) -> None:
        if self._rounded != rounded:
            self._rounded = rounded
            self._base = None
            self.update()

    def _tick(self) -> None:
        if not self.isVisible():
            return
        app = QApplication.instance()
        if app is not None and app.applicationState() != Qt.ApplicationActive:
            return
        self._t += self._dt
        self.update()

    def _base_layer(self, iw, ih):
        if self._base is not None and self._base.width() == iw and self._base.height() == ih:
            return self._base
        img = QImage(QSize(iw, ih), QImage.Format_ARGB32_Premultiplied)
        img.fill(Qt.transparent)
        p = QPainter(img)
        p.setRenderHint(QPainter.Antialiasing, True)
        radius = (12.0 if self._rounded else 0.0) / self.DOWNSCALE
        path = QPainterPath()
        path.addRoundedRect(QRectF(0, 0, iw, ih), radius, radius)
        p.fillPath(path, QColor("#141416") if self._dark else QColor("#F3F3F5"))
        p.end()
        self._base = img
        return img

    def paintEvent(self, _event) -> None:
        w, h = self.width(), self.height()
        if w <= 1 or h <= 1:
            return
        iw, ih = max(1, w // self.DOWNSCALE), max(1, h // self.DOWNSCALE)
        if self._buf is None or self._buf.width() != iw or self._buf.height() != ih:
            self._buf = QImage(QSize(iw, ih), QImage.Format_ARGB32_Premultiplied)
            self._base = None
        buf = self._buf

        p = QPainter(buf)
        p.setRenderHint(QPainter.Antialiasing, True)
        p.setCompositionMode(QPainter.CompositionMode_Source)
        p.drawImage(0, 0, self._base_layer(iw, ih))

        radius = (12.0 if self._rounded else 0.0) / self.DOWNSCALE
        path = QPainterPath()
        path.addRoundedRect(QRectF(0, 0, iw, ih), radius, radius)
        p.setClipPath(path)

        if self._dark:
            blobs, mode = self.BLOBS_DARK, QPainter.CompositionMode_Plus
        else:
            blobs, mode = self.BLOBS_LIGHT, QPainter.CompositionMode_SourceOver

        p.setCompositionMode(mode)
        p.setPen(Qt.NoPen)

        m = min(iw, ih)
        t = self._t
        for color, kr, ax, ay, sx, sy, phase, alpha in blobs:
            cx = iw * (0.5 + ax * math.sin(t * sx * 2.0 + phase))
            cy = ih * (0.5 + ay * math.cos(t * sy * 2.0 + phase * 1.3))
            r = m * kr * (1.0 + 0.10 * math.sin(t * 0.6 + phase))
            col = QColor(color)
            col.setAlpha(alpha)
            mid = QColor(col)
            mid.setAlpha(int(alpha * 0.45))
            clear = QColor(col)
            clear.setAlpha(0)
            grad = QRadialGradient(QPointF(cx, cy), r)
            grad.setColorAt(0.0, col)
            grad.setColorAt(0.55, mid)
            grad.setColorAt(1.0, clear)
            p.setBrush(QBrush(grad))
            p.drawEllipse(QPointF(cx, cy), r, r)

        p.setCompositionMode(QPainter.CompositionMode_SourceOver)
        veil = QColor(20, 20, 22, 104) if self._dark else QColor(246, 246, 248, 118)
        p.fillPath(path, veil)
        p.end()

        painter = QPainter(self)
        painter.setRenderHint(QPainter.SmoothPixmapTransform, True)
        painter.drawImage(self.rect(), buf)
        painter.end()


def load_theme() -> str:
    s = QSettings("StudyMaterials", "Admin")
    t = s.value("theme", "")
    return t if t in ("light", "dark") else "dark"


def save_theme(t: str) -> None:
    QSettings("StudyMaterials", "Admin").setValue("theme", t)


QSS_TEMPLATE = """
* { font-family: "Segoe UI", Arial, sans-serif; font-size: 13px; }
QWidget { color: __TEXT__; }
QMainWindow, QDialog { background: __BG__; }
QWidget#Root, QWidget#Content, QStackedWidget, QStackedWidget > QWidget,
QScrollArea, QScrollArea > QWidget > QWidget { background: transparent; }
QWidget#Root { border: 1px solid __SEP__; border-radius: 4px; }
QWidget#Root[maximized="true"] { border: none; border-radius: 0; }
QScrollArea { border: none; }
QScrollBar:vertical { background: transparent; width: 8px; margin: 0; }
QScrollBar::handle:vertical { background: __SCROLL__; border-radius: 3px; min-height: 28px; }
QScrollBar::handle:vertical:hover { background: __SCROLL_H__; }
QScrollBar::add-line:vertical, QScrollBar::sub-line:vertical,
QScrollBar:horizontal { height: 0; }
QScrollBar::add-page:vertical, QScrollBar::sub-page:vertical { background: transparent; }

QFrame#Toolbar { background: __TOOLBAR__; border: none; border-bottom: 1px solid __SEP__; }
QFrame#Card, QFrame#GlassCard { background: __CARD__; border: 1px solid __SEP__; border-radius: 4px; }
QFrame#FileRow { background: __ROW__; border: 1px solid __SEP__; border-radius: 4px; }
QFrame#FileRow:hover, QFrame#ItemCard:hover { background: __HOVER__; }
QFrame#ItemCard { background: transparent; border: 1px solid transparent; }
QFrame#Segmented { background: __SEG_BG__; border: 1px solid __SEP__; border-radius: 4px; }

QLabel#Title { font-size: 20px; font-weight: 600; }
QLabel#Subtitle, QLabel#HeaderSub, QLabel#FileMeta, QLabel#FieldLabel { color: __SUB__; font-size: 11px; }
QLabel#HeaderTitle, QLabel#SectionTitle, QLabel#CardTitle { font-size: 13px; font-weight: 600; }
QLabel#FileName { font-size: 12px; }
QLabel#Badge { background: __BADGE_BG__; color: __ACCENT_TEXT__; border: 1px solid __SEP__; border-radius: 3px; font-size: 9px; font-weight: 600; }
QLabel#Avatar { background: __ACCENT__; color: white; border: none; border-radius: 20px; font-weight: 600; }
QLabel#Empty { color: __SUB__; padding: 14px; }

QLineEdit, QTextEdit, QPlainTextEdit, QComboBox, QDateTimeEdit {
    background: __FIELD__; border: 1px solid __FIELD_BORDER__;
    border-radius: 4px; padding: 6px 8px; selection-background-color: __ACCENT__;
    selection-color: white;
}
QLineEdit:focus, QTextEdit:focus, QPlainTextEdit:focus,
QComboBox:focus, QDateTimeEdit:focus { border: 1px solid __ACCENT__; }
QComboBox::drop-down, QDateTimeEdit::drop-down { border: none; width: 20px; }
QComboBox QAbstractItemView { background: __POPUP__; border: 1px solid __SEP__; selection-background-color: __ACCENT__; selection-color: white; }
QDateTimeEdit:disabled { color: __SUB__; background: __ROW__; }

QPushButton { background: __BTN__; border: 1px solid __BTN_BORDER__; border-radius: 4px; padding: 6px 12px; }
QPushButton:hover { background: __BTN_HOVER__; }
QPushButton:pressed { background: __BTN_PRESS__; }
QPushButton:disabled { color: __SUB__; background: __ROW__; border-color: __SEP__; }
QPushButton#Primary { background: __ACCENT__; color: white; border: 1px solid __ACCENT__; }
QPushButton#Primary:hover { background: __ACCENT_HOVER__; }
QPushButton#Primary:disabled { background: __ROW__; color: __SUB__; border-color: __SEP__; }
QPushButton#Ghost { background: transparent; border: 1px solid transparent; color: __ACCENT_TEXT__; }
QPushButton#Ghost:hover { background: __ACCENT_SOFT__; }
QPushButton#ThemeButton { background: __BTN__; border: 1px solid __BTN_BORDER__; border-radius: 14px; padding: 0; }
QPushButton#SegBtn { background: transparent; border: none; padding: 5px 14px; color: __TEXT__; }
QPushButton#SegBtn:hover { background: __SEG_HOVER__; }
QPushButton#SegBtn[active="true"] { background: __SEG_ACTIVE__; font-weight: 600; }
QPushButton#CheckBtn { background: __BTN__; border: 1px solid __BTN_BORDER__; border-radius: 4px; padding: 4px 10px; }

QPushButton[btn_type="min"], QPushButton[btn_type="max"], QPushButton[btn_type="close"] { background: transparent; border: none; border-radius: 0; }
QPushButton[btn_type="min"]:hover, QPushButton[btn_type="max"]:hover { background: __HOVER__; }
QPushButton[btn_type="close"]:hover { background: #C42B1C; }
QPushButton[btn_type="min"][light="true"]:hover, QPushButton[btn_type="max"][light="true"]:hover { background: rgba(0,0,0,0.06); }
QLabel#Toast { background: __TOAST_BG__; color: __TOAST_TEXT__; border-radius: 4px; padding: 8px 14px; }
QLabel#Toast[error="true"] { background: #D93025; color: white; }
"""


def build_qss(dark: bool) -> str:
    if dark:
        tokens = dict(
            BG="#1C1C1E", TOOLBAR="rgba(38,38,41,0.92)", CARD="rgba(44,44,46,0.88)",
            POPUP="#2C2C2E", SEP="rgba(255,255,255,0.09)",
            GLASS="rgba(44,44,46,0.55)", GLASS_BORDER="rgba(255,255,255,0.11)",
            TEXT="#FFFFFF", SUB="#98989D",
            FIELD="rgba(255,255,255,0.06)", FIELD_BORDER="rgba(255,255,255,0.12)",
            FIELD_FOCUS="rgba(255,255,255,0.10)",
            BTN="#3A3A3C", BTN_BORDER="rgba(255,255,255,0.08)",
            BTN_HOVER="#48484A", BTN_PRESS="#2C2C2E",
            ACCENT="#0A84FF", ACCENT_TEXT="#0A84FF", ACCENT_HOVER="#3D9BFF",
            ACCENT_SOFT="rgba(10,132,255,0.16)",
            SEG_BG="rgba(255,255,255,0.07)", SEG_ACTIVE="#636366", SEG_HOVER="rgba(255,255,255,0.06)",
            ROW="rgba(255,255,255,0.05)", HOVER="rgba(255,255,255,0.09)",
            BADGE_BG="rgba(255,255,255,0.10)", BADGE_BORDER="transparent",
            TOAST_BG="rgba(44,44,46,0.97)", TOAST_TEXT="#FFFFFF",
            SCROLL="rgba(255,255,255,0.22)", SCROLL_H="rgba(255,255,255,0.36)",
        )
    else:
        tokens = dict(
            BG="#ECECEE", TOOLBAR="rgba(250,250,251,0.94)", CARD="rgba(255,255,255,0.90)",
            POPUP="#FFFFFF", SEP="rgba(0,0,0,0.09)",
            GLASS="rgba(255,255,255,0.60)", GLASS_BORDER="rgba(0,0,0,0.07)",
            TEXT="#1D1D1F", SUB="#86868B",
            FIELD="#F5F5F7", FIELD_BORDER="rgba(0,0,0,0.10)",
            FIELD_FOCUS="#FFFFFF",
            BTN="#FFFFFF", BTN_BORDER="rgba(0,0,0,0.12)",
            BTN_HOVER="#F2F2F5", BTN_PRESS="#E8E8EC",
            ACCENT="#007AFF", ACCENT_TEXT="#007AFF", ACCENT_HOVER="#0A6FE0",
            ACCENT_SOFT="rgba(0,122,255,0.10)",
            SEG_BG="rgba(0,0,0,0.06)", SEG_ACTIVE="#FFFFFF", SEG_HOVER="rgba(0,0,0,0.04)",
            ROW="rgba(0,0,0,0.035)", HOVER="rgba(0,0,0,0.06)",
            BADGE_BG="rgba(0,0,0,0.05)", BADGE_BORDER="transparent",
            TOAST_BG="rgba(28,28,30,0.95)", TOAST_TEXT="#FFFFFF",
            SCROLL="rgba(0,0,0,0.20)", SCROLL_H="rgba(0,0,0,0.36)",
        )
    qss = QSS_TEMPLATE
    for k, v in tokens.items():
        qss = qss.replace("__" + k + "__", v)
    return qss


class Toast(QLabel):
    def __init__(self, parent):
        super().__init__(parent)
        self.setObjectName("Toast")
        self.setAlignment(Qt.AlignCenter)
        self.hide()
        self._fx = QGraphicsOpacityEffect(self)
        self.setGraphicsEffect(self._fx)
        self._timer = QTimer(self)
        self._timer.setSingleShot(True)
        self._timer.timeout.connect(self._fade_out)

    def show_message(self, text, error=False, ms=2400):
        self.setProperty("error", error)
        self.style().unpolish(self)
        self.style().polish(self)
        self.setText(text)
        self.adjustSize()
        self._place()
        self.show()
        self.raise_()
        self._fx.setOpacity(0.0)
        self._anim = QPropertyAnimation(self._fx, b"opacity", self)
        self._anim.setDuration(180)
        self._anim.setStartValue(0.0)
        self._anim.setEndValue(1.0)
        self._anim.start()
        self._timer.start(ms)

    def _place(self):
        p = self.parentWidget()
        if p: self.move((p.width() - self.width()) // 2, p.height() - self.height() - 28)

    def _fade_out(self):
        self._anim = QPropertyAnimation(self._fx, b"opacity", self)
        self._anim.setDuration(240)
        self._anim.setStartValue(self._fx.opacity())
        self._anim.setEndValue(0.0)
        self._anim.finished.connect(self.hide)
        self._anim.start()


class ClickableCard(QFrame):
    clicked = Signal()

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setObjectName("ItemCard")
        self.setCursor(Qt.PointingHandCursor)
        self.setAttribute(Qt.WA_Hover, True)

    def mouseReleaseEvent(self, e):
        if e.button() == Qt.LeftButton and self.rect().contains(e.position().toPoint()): self.clicked.emit()
        super().mouseReleaseEvent(e)


class CopyLabel(QLabel):
    def __init__(self, text="", on_copy=None, parent=None):
        super().__init__(text, parent)
        self.setCursor(Qt.PointingHandCursor)
        self.setToolTip("Нажмите, чтобы скопировать")
        self._on_copy = on_copy

    def mouseReleaseEvent(self, e):
        if e.button() == Qt.LeftButton:
            txt = self.text()
            if txt:
                QApplication.clipboard().setText(txt)
                if self._on_copy: self._on_copy(txt)
        super().mouseReleaseEvent(e)


def new_card(title="", shadow=True, name="Card"):
    card = QFrame()
    card.setObjectName(name)
    if shadow:
        eff = QGraphicsDropShadowEffect(card)
        eff.setBlurRadius(16)
        eff.setOffset(0, 2)
        eff.setColor(QColor(0, 0, 0, 18))
        card.setGraphicsEffect(eff)
    v = QVBoxLayout(card)
    v.setContentsMargins(18, 14, 18, 16)
    v.setSpacing(8)
    if title:
        lab = QLabel(title)
        lab.setObjectName("SectionTitle")
        v.addWidget(lab)
    return card, v


def badge_for(ext):
    lab = QLabel((ext or "file").upper()[:4])
    lab.setObjectName("Badge")
    lab.setAlignment(Qt.AlignCenter)
    lab.setFixedSize(46, 32)
    return lab


class PreviewDialog(QDialog):
    def __init__(self, path: Path, parent=None):
        super().__init__(parent)
        self.setWindowTitle(path.name)
        self.resize(920, 720)
        ext = path.suffix.lower().lstrip(".")
        lay = QVBoxLayout(self)
        lay.setContentsMargins(16, 16, 16, 16)
        lay.setSpacing(12)
        title = QLabel(path.name)
        title.setObjectName("CardTitle")
        lay.addWidget(title)
        lay.addWidget(self._build_viewer(path, ext), 1)
        bar = QHBoxLayout()
        bar.addStretch(1)
        open_btn = QPushButton("Открыть в системе")
        open_btn.setObjectName("Ghost")
        open_btn.clicked.connect(lambda: QDesktopServices.openUrl(QUrl.fromLocalFile(str(path))))
        close_btn = QPushButton("Закрыть")
        close_btn.clicked.connect(self.accept)
        bar.addWidget(open_btn)
        bar.addWidget(close_btn)
        lay.addLayout(bar)

    def _build_viewer(self, path: Path, ext: str):
        if ext in IMAGE_EXT:
            lbl = QLabel()
            lbl.setAlignment(Qt.AlignCenter)
            pix = QPixmap(str(path))
            if not pix.isNull():
                lbl.setPixmap(pix.scaled(860, 600, Qt.KeepAspectRatio, Qt.SmoothTransformation))
            else:
                lbl.setText("Не удалось отобразить изображение")
            return lbl
        if ext in TEXT_EXT:
            te = QPlainTextEdit()
            te.setReadOnly(True)
            try:
                te.setPlainText(path.read_text(encoding="utf-8", errors="replace")[:300000])
            except Exception as exc:
                te.setPlainText(str(exc))
            return te
        if ext == "docx":
            try:
                with zipfile.ZipFile(path) as z:
                    xml = z.read("word/document.xml").decode("utf-8", "replace")
                xml = xml.replace("</w:p>", "\n")
                text = re.sub(r"<[^>]+>", "", xml)
                text = re.sub(r"\n{3,}", "\n\n", text).strip()
                te = QPlainTextEdit()
                te.setReadOnly(True)
                te.setPlainText(text or "(документ пуст)")
                return te
            except Exception:
                pass
        if ext == "pdf" and HAS_PDF:
            try:
                doc = QPdfDocument(self)
                doc.load(str(path))
                view = QPdfView(self)
                view.setDocument(doc)
                view.setPageMode(QPdfView.PageMode.MultiPage)
                view.setZoomMode(QPdfView.ZoomMode.FitToWidth)
                return view
            except Exception:
                pass
        msg = QLabel("Встроенный просмотр недоступен.\nОткройте файл в системе.")
        msg.setAlignment(Qt.AlignCenter)
        msg.setObjectName("Empty")
        return msg


class GroupsPage(QWidget):
    def __init__(self, win):
        super().__init__()
        self.win = win
        outer = QVBoxLayout(self)
        outer.setContentsMargins(0, 0, 0, 0)
        scroll = SmoothScrollArea()
        outer.addWidget(scroll)
        content = QWidget()
        content.setObjectName("Content")
        scroll.setWidget(content)
        self.lay = QVBoxLayout(content)
        self.lay.setContentsMargins(26, 22, 26, 32)
        self.lay.setSpacing(16)
        card, v = new_card("Список групп", shadow=False, name="GlassCard")
        self.groups_box = QVBoxLayout()
        self.groups_box.setSpacing(8)
        v.addLayout(self.groups_box)
        self.lay.addWidget(card)
        self.lay.addStretch(1)
        self._sig = None
        self._token = 0
        self._rendered = False
        self._has_loaded = False

    @staticmethod
    def _signature(data):
        if data is None:
            return None
        return json.dumps(data, ensure_ascii=False, sort_keys=True)

    def refresh(self, force=False):
        self._token += 1
        token = self._token
        if not self._rendered:
            self._show_loading()
        run_async(api_get, lambda data: self._on_data(token, force, data), "/api/groups")

    def _show_loading(self):
        clear_layout(self.groups_box)
        self.groups_box.addWidget(make_loading_row("Загрузка групп…"))

    def _on_data(self, token, force, data):
        if token != self._token:
            return
        sig = self._signature(data)
        if self._has_loaded and not force and sig == self._sig:
            return
        self._sig = sig
        self._has_loaded = True
        self._rendered = True
        self._build(data)

    def _build(self, data):
        clear_layout(self.groups_box)
        if data is None:
            lab = QLabel("Нет связи с сервером")
            lab.setObjectName("Empty")
            self.groups_box.addWidget(lab)
            return
        for info in data:
            card = ClickableCard()
            h = QHBoxLayout(card)
            h.setContentsMargins(16, 12, 16, 12)
            h.setSpacing(12)
            col = QVBoxLayout()
            col.setSpacing(2)
            title = QLabel(info["group_name"])
            title.setObjectName("CardTitle")
            meta = QLabel(
                f"{info['members']} {plural(info['members'], 'участник', 'участника', 'участников')} · {info['files']} {plural(info['files'], 'файл', 'файла', 'файлов')}")
            meta.setObjectName("FileMeta")
            col.addWidget(title)
            col.addWidget(meta)
            h.addLayout(col, 1)
            chev = QLabel("›")
            chev.setObjectName("FileMeta")
            h.addWidget(chev)
            card.clicked.connect(lambda grp=info["group_name"]: self.win.go_group(grp))
            self.groups_box.addWidget(card)


class GroupPage(QWidget):
    def __init__(self, win):
        super().__init__()
        self.win = win
        self.group = ""
        self.rows = []
        self._practice_cache = {}
        self._sig = None
        self._gen = 0
        self._rendered = False
        self._has_loaded = False
        outer = QVBoxLayout(self)
        outer.setContentsMargins(0, 0, 0, 0)
        scroll = SmoothScrollArea()
        outer.addWidget(scroll)
        content = QWidget()
        content.setObjectName("Content")
        scroll.setWidget(content)
        lay = QVBoxLayout(content)
        lay.setContentsMargins(26, 22, 26, 32)
        lay.setSpacing(16)
        card, v = new_card()
        self.group_title = CopyLabel("",
                                     on_copy=lambda t: self.win.toast.show_message(f"Скопировано: {t[:40]}", ms=1200))
        self.group_title.setObjectName("Title")
        title_row = QHBoxLayout()
        title_row.setSpacing(12)
        title_row.addWidget(self.group_title, 1)
        self.export_btn = QPushButton("Скачать Excel")
        self.export_btn.setObjectName("Primary")
        self.export_btn.setCursor(Qt.PointingHandCursor)
        self.export_btn.setToolTip("Экспорт практик и статусов проверки всей группы в Excel")
        self.export_btn.setEnabled(False)
        self.export_btn.clicked.connect(self.export_excel)
        title_row.addWidget(self.export_btn)
        self.group_meta = QLabel("")
        self.group_meta.setObjectName("Subtitle")
        v.addLayout(title_row)
        v.addWidget(self.group_meta)
        lay.addWidget(card)
        card, v = new_card("Участники", shadow=False)
        row = QHBoxLayout()
        row.setSpacing(10)
        self.search = QLineEdit()
        self.search.setPlaceholderText("Поиск по имени и фамилии…")
        self.search.textChanged.connect(self.refresh_members)
        row.addWidget(self.search, 1)
        self.practice_combo = QComboBox()
        self.practice_combo.setMinimumWidth(170)
        self.practice_combo.setToolTip("Показать только тех, кто сдал выбранную практику")
        self.practice_combo.addItem("Все практики", 0)
        for n in range(1, 21):
            self.practice_combo.addItem(f"Практика {n}", n)
        self.practice_combo.currentIndexChanged.connect(self.refresh_members)
        row.addWidget(self.practice_combo)
        self.reset_btn = QPushButton("Сбросить")
        self.reset_btn.setObjectName("Ghost")
        self.reset_btn.setCursor(Qt.PointingHandCursor)
        self.reset_btn.clicked.connect(self._reset_filters)
        self.reset_btn.hide()
        row.addWidget(self.reset_btn)
        v.addLayout(row)
        self.members_box = QVBoxLayout()
        self.members_box.setSpacing(8)
        v.addLayout(self.members_box)
        lay.addWidget(card)
        lay.addStretch(1)

    def practice_filter(self) -> int:
        data = self.practice_combo.currentData()
        return int(data or 0)

    def _practice_of_row(self, row) -> set:
        pr = row.get("practices")
        if pr is not None:
            return {int(x) for x in pr}
        return self._practice_cache.get(row["id"], set())

    def _reset_filters(self):
        self.search.blockSignals(True)
        self.search.clear()
        self.search.blockSignals(False)
        self.practice_combo.blockSignals(True)
        self.practice_combo.setCurrentIndex(0)
        self.practice_combo.blockSignals(False)
        self.refresh_members()

    def load(self, group, reset=True):
        self.group = group
        self._gen += 1
        if not reset:
            self.refresh()
            return
        self.rows = []
        self.export_btn.setEnabled(False)
        self._practice_cache.clear()
        self._sig = None
        self._rendered = False
        self._has_loaded = False
        self.search.blockSignals(True)
        self.search.clear()
        self.search.blockSignals(False)
        self.practice_combo.blockSignals(True)
        self.practice_combo.setCurrentIndex(0)
        self.practice_combo.blockSignals(False)
        self.refresh()

    def refresh(self, force=False):
        group = self.group
        gen = self._gen
        if not self._rendered:
            self._show_loading()
        run_async(api_get, lambda data: self._on_data(gen, force, data),
                  f"/api/groups/{group}/participants")

    def _show_loading(self):
        clear_layout(self.members_box)
        self.members_box.addWidget(make_loading_row("Загрузка участников…"))

    def _on_data(self, gen, force, data):
        if gen != self._gen:
            return
        sig = GroupsPage._signature(data)
        if self._has_loaded and not force and sig == self._sig:
            return
        self._sig = sig
        self._has_loaded = True
        self._rendered = True
        self.rows = data if data is not None else []
        self.export_btn.setEnabled(bool(self.rows))
        self.refresh_members()

    def export_excel(self):
        if not self.group or not self.rows:
            self.win.toast.show_message("В группе нет участников для экспорта", error=True)
            return

        group_name = self.group
        safe_group = re.sub(r"[\\/:*?\"<>|]+", "_", group_name).strip(" ._") or "Группа"
        default_path = Path.home() / f"{safe_group}_отчёт.xlsx"
        dest, _ = QFileDialog.getSaveFileName(
            self.win,
            "Сохранить отчёт группы",
            str(default_path),
            "Книга Excel (*.xlsx)",
        )
        if not dest:
            return
        if not dest.lower().endswith(".xlsx"):
            dest += ".xlsx"

        members = [dict(row) for row in self.rows]
        checked_by_pid = {}
        settings = QSettings("StudyMaterials", "Admin")
        for row in members:
            pid = row.get("id")
            raw = settings.value(f"checked_{pid}", "[]")
            try:
                values = json.loads(raw) if isinstance(raw, str) else raw
                checked_by_pid[pid] = {str(value) for value in values} if isinstance(values, list) else set()
            except Exception:
                checked_by_pid[pid] = set()

        self.export_btn.setEnabled(False)
        self.win.toast.show_message(f"Формирую Excel: {len(members)} участников…", ms=60000)

        def build_report():
            try:
                from openpyxl import Workbook
                from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
                from openpyxl.utils import get_column_letter

                participant_data = []
                failed = 0
                all_practices = set()
                for member in members:
                    pid = member.get("id")
                    details = api_get(f"/api/participants/{pid}")
                    loaded = isinstance(details, dict)
                    if not loaded:
                        failed += 1
                        details = {}
                    submissions = details.get("submissions") or []
                    normalized = []
                    for submission in submissions:
                        try:
                            practice_number = int(submission.get("practice_number") or 0)
                        except (TypeError, ValueError):
                            practice_number = 0
                        if practice_number > 0:
                            all_practices.add(practice_number)
                        checked_key = f"{submission.get('practice_number', 0)}|{submission.get('created_at', '')}"
                        normalized.append({
                            "practice_number": practice_number,
                            "created_at": submission.get("created_at") or "",
                            "comment": submission.get("comment") or "",
                            "files": submission.get("files") or [],
                            "checked": checked_key in checked_by_pid.get(pid, set()),
                        })
                    participant_data.append({
                        "id": pid,
                        "first_name": details.get("first_name") or member.get("first_name") or "",
                        "last_name": details.get("last_name") or member.get("last_name") or "",
                        "files_count": details.get("total_files", member.get("files_count", 0)) or 0,
                        "loaded": loaded,
                        "submissions": normalized,
                    })

                wb = Workbook()
                summary = wb.active
                summary.title = "Сводка"
                submissions_ws = wb.create_sheet("Отправки")
                files_ws = wb.create_sheet("Файлы")
                wb.properties.title = f"Отчёт группы {group_name}"
                wb.properties.subject = "Выполнение и проверка практик"
                wb.properties.creator = "StudyMaterials Admin"

                header_fill = PatternFill("solid", fgColor="24476B")
                header_font = Font(name="Arial", size=10, bold=True, color="FFFFFF")
                body_font = Font(name="Arial", size=10, color="202124")
                thin_gray = Side(style="thin", color="D9E1EA")
                body_border = Border(bottom=thin_gray)
                green_fill = PatternFill("solid", fgColor="D9EAD3")
                yellow_fill = PatternFill("solid", fgColor="FFF2CC")
                red_fill = PatternFill("solid", fgColor="FCE4D6")
                muted_fill = PatternFill("solid", fgColor="E7E6E6")

                def prepare_sheet(ws, headers):
                    ws.append(headers)
                    ws.freeze_panes = "A2"
                    ws.sheet_view.showGridLines = False
                    ws.sheet_view.zoomScale = 90
                    ws.auto_filter.ref = f"A1:{get_column_letter(len(headers))}1"
                    for cell in ws[1]:
                        cell.fill = header_fill
                        cell.font = header_font
                        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
                    ws.row_dimensions[1].height = 30

                practice_numbers = sorted(set(range(1, 21)) | all_practices)
                summary_headers = [
                    "Группа", "ID участника", "Фамилия", "Имя", "Файлов всего",
                    "Практик сдано", "Отправок всего", "Проверено отправок",
                    "Не проверено отправок",
                ] + [f"Практика {number}" for number in practice_numbers]
                prepare_sheet(summary, summary_headers)

                submissions_headers = [
                    "Группа", "ID участника", "Фамилия", "Имя", "Практика", "Статус",
                    "Дата отправки", "Комментарий", "Файлов", "Размер файлов, байт", "Названия файлов",
                ]
                prepare_sheet(submissions_ws, submissions_headers)
                files_headers = [
                    "Группа", "ID участника", "Фамилия", "Имя", "Практика", "Статус проверки",
                    "Дата отправки", "Файл", "Расширение", "Размер, байт",
                ]
                prepare_sheet(files_ws, files_headers)

                for participant in participant_data:
                    submissions = participant["submissions"]
                    by_practice = {}
                    checked_count = 0
                    for item in submissions:
                        by_practice.setdefault(item["practice_number"], []).append(item)
                        checked_count += int(item["checked"])

                    completed_practices = sum(1 for number, items in by_practice.items()
                                              if number > 0 and items)
                    summary_row = [
                        group_name, participant["id"], participant["last_name"], participant["first_name"],
                        participant["files_count"], completed_practices if participant["loaded"] else "—",
                        len(submissions) if participant["loaded"] else "—",
                        checked_count if participant["loaded"] else "—",
                        (len(submissions) - checked_count) if participant["loaded"] else "—",
                    ]
                    for number in practice_numbers:
                        if not participant["loaded"]:
                            status = "Нет данных"
                        else:
                            items = by_practice.get(number, [])
                            if not items:
                                status = "Не сдана"
                            else:
                                checked_for_practice = sum(int(item["checked"]) for item in items)
                                if checked_for_practice == len(items):
                                    status = "Проверено"
                                elif checked_for_practice:
                                    status = f"Частично проверено ({checked_for_practice}/{len(items)})"
                                else:
                                    status = "Сдано"
                        summary_row.append(status)
                    summary.append(summary_row)

                    if not participant["loaded"]:
                        submissions_ws.append([
                            group_name, participant["id"], participant["last_name"], participant["first_name"],
                            "—", "Не удалось загрузить данные", "", "", 0, 0, "",
                        ])
                        continue

                    for item in submissions:
                        status = "Проверено" if item["checked"] else "Сдано, не проверено"
                        file_names = [str(file.get("original_name") or "") for file in item["files"]]
                        total_size = sum(int(file.get("size") or 0) for file in item["files"])
                        date_value = parse_dt(item["created_at"]) or item["created_at"]
                        practice_label_value = practice_label(item["practice_number"])
                        submissions_ws.append([
                            group_name, participant["id"], participant["last_name"], participant["first_name"],
                            practice_label_value, status, date_value, item["comment"],
                            len(item["files"]), total_size, "\n".join(name for name in file_names if name),
                        ])
                        for file in item["files"]:
                            files_ws.append([
                                group_name, participant["id"], participant["last_name"], participant["first_name"],
                                practice_label_value, status, date_value,
                                file.get("original_name") or "", file.get("extension") or "",
                                int(file.get("size") or 0),
                            ])

                for ws in (summary, submissions_ws, files_ws):
                    if ws.max_row > 1:
                        ws.auto_filter.ref = ws.dimensions
                    for row_cells in ws.iter_rows(min_row=2):
                        for cell in row_cells:
                            cell.font = body_font
                            cell.border = body_border
                            cell.alignment = Alignment(vertical="top", wrap_text=True)
                    for column_cells in ws.columns:
                        column_letter = get_column_letter(column_cells[0].column)
                        max_length = max((len(str(cell.value or "")) for cell in column_cells), default=0)
                        ws.column_dimensions[column_letter].width = min(max(max_length + 2, 12), 42)

                for row_cells in summary.iter_rows(min_row=2, min_col=10):
                    for cell in row_cells:
                        value = str(cell.value or "")
                        if value == "Проверено":
                            cell.fill = green_fill
                        elif value == "Сдано":
                            cell.fill = yellow_fill
                        elif value == "Не сдана":
                            cell.fill = red_fill
                        elif value == "Нет данных":
                            cell.fill = muted_fill

                for ws in (submissions_ws, files_ws):
                    for row_cells in ws.iter_rows(min_row=2):
                        status_cell = row_cells[5]
                        if status_cell.value == "Проверено":
                            status_cell.fill = green_fill
                        elif status_cell.value == "Сдано, не проверено":
                            status_cell.fill = yellow_fill
                        elif status_cell.value == "Не удалось загрузить данные":
                            status_cell.fill = muted_fill

                for ws in (submissions_ws, files_ws):
                    for row_cells in ws.iter_rows(min_row=2):
                        for cell in row_cells:
                            if isinstance(cell.value, datetime.datetime):
                                cell.number_format = "DD.MM.YYYY HH:MM"
                summary.column_dimensions["A"].width = 22
                summary.column_dimensions["B"].width = 15
                summary.column_dimensions["C"].width = 23
                summary.column_dimensions["D"].width = 20
                summary.column_dimensions["E"].width = 14
                summary.column_dimensions["F"].width = 15
                summary.column_dimensions["G"].width = 15
                summary.column_dimensions["H"].width = 19
                summary.column_dimensions["I"].width = 20
                for number in range(10, summary.max_column + 1):
                    summary.column_dimensions[get_column_letter(number)].width = 23

                submissions_ws.column_dimensions["A"].width = 22
                submissions_ws.column_dimensions["C"].width = 23
                submissions_ws.column_dimensions["D"].width = 20
                submissions_ws.column_dimensions["H"].width = 36
                submissions_ws.column_dimensions["K"].width = 42
                files_ws.column_dimensions["A"].width = 22
                files_ws.column_dimensions["C"].width = 23
                files_ws.column_dimensions["D"].width = 20
                files_ws.column_dimensions["H"].width = 42

                wb.save(dest)
                return {"error": None, "failed": failed, "participants": len(participant_data),
                        "submissions": sum(len(item["submissions"]) for item in participant_data)}
            except Exception as exc:
                return {"error": str(exc), "failed": 0, "participants": len(members), "submissions": 0}

        def on_done(result):
            self.export_btn.setEnabled(bool(self.rows))
            if not result:
                self.win.toast.show_message("Не удалось сформировать Excel", error=True)
                return
            if result.get("error"):
                error_text = result["error"]
                if "openpyxl" in error_text.lower() or "no module named" in error_text.lower():
                    error_text = "Установите библиотеку: pip install openpyxl"
                self.win.toast.show_message(f"Ошибка Excel: {error_text}", error=True, ms=6000)
                return
            message = f"Excel сохранён: {Path(dest).name}"
            if result.get("failed"):
                message += f" · не загружено участников: {result['failed']}"
            self.win.toast.show_message(message, ms=5000)

        run_async(build_report, on_done)

    def refresh_members(self):
        if not self.group:
            clear_layout(self.members_box)
            return
        practice = self.practice_filter()
        if practice:
            missing = [r["id"] for r in self.rows
                       if r.get("practices") is None and r["id"] not in self._practice_cache]
            if missing:
                self._fetch_practices(missing)
                return
        self._render_members()

    def _fetch_practices(self, pids):
        gen = self._gen

        def fetch_all():
            out = {}
            for pid in pids:
                data = api_get(f"/api/participants/{pid}")
                found = set()
                if data:
                    for sub in data.get("submissions", []):
                        try:
                            n = int(sub.get("practice_number") or 0)
                        except (TypeError, ValueError):
                            continue
                        if n > 0:
                            found.add(n)
                out[pid] = found
            return out

        def on_done(result):
            if gen != self._gen:
                return
            for pid, found in (result or {}).items():
                self._practice_cache[pid] = found
            self._render_members()

        run_async(fetch_all, on_done)

    def _render_members(self):
        clear_layout(self.members_box)
        rows = self.rows
        text = self.search.text().strip().lower()
        if text:
            rows = [r for r in rows if text in r["first_name"].lower() or text in r[
                "last_name"].lower() or text in f"{r['first_name']} {r['last_name']}".lower()]
        practice = self.practice_filter()
        if practice:
            rows = [r for r in rows if practice in self._practice_of_row(r)]
        has_filter = bool(text) or bool(practice)
        if self.reset_btn is not None:
            self.reset_btn.setVisible(has_filter)

        total_members = len(rows)
        total_files = sum(r["files_count"] for r in rows)
        self.group_title.setText(self.group)
        if practice:
            meta = (f"Практика {practice} · {total_members} "
                    f"{plural(total_members, 'участник', 'участника', 'участников')} · "
                    f"{total_files} {plural(total_files, 'файл', 'файла', 'файлов')}")
        else:
            meta = (f"{total_members} {plural(total_members, 'участник', 'участника', 'участников')} · "
                    f"{total_files} {plural(total_files, 'файл', 'файла', 'файлов')}")
        self.group_meta.setText(meta)

        if not rows:
            if practice:
                msg = f"Практику {practice} в этой группе никто не сдал"
            elif text:
                msg = "Участники не найдены"
            else:
                msg = "В группе пока нет участников"
            empty = QLabel(msg)
            empty.setObjectName("Empty")
            self.members_box.addWidget(empty)
            return
        for row in rows:
            card = ClickableCard()
            h = QHBoxLayout(card)
            h.setContentsMargins(16, 12, 16, 12)
            h.setSpacing(12)
            avatar = QLabel((row["first_name"][:1] + row["last_name"][:1]).upper())
            avatar.setObjectName("Avatar")
            avatar.setAlignment(Qt.AlignCenter)
            avatar.setFixedSize(42, 42)
            h.addWidget(avatar)
            col = QVBoxLayout()
            col.setSpacing(2)
            name = QLabel(f'{row["last_name"]} {row["first_name"]}')
            name.setObjectName("CardTitle")
            if practice:
                meta_text = f"Сдал практику {practice} · всего {row['files_count']} " \
                            f"{plural(row['files_count'], 'файл', 'файла', 'файлов')}"
            else:
                meta_text = (f'{row["files_count"]} {plural(row["files_count"], "файл", "файла", "файлов")} · '
                             f'последняя отправка: {human_dt(row["last_sub"] or "")}')
            meta = QLabel(meta_text)
            meta.setObjectName("FileMeta")
            col.addWidget(name)
            col.addWidget(meta)
            h.addLayout(col, 1)
            chev = QLabel("›")
            chev.setObjectName("FileMeta")
            h.addWidget(chev)
            card.clicked.connect(
                lambda pid=row["id"], pr=practice: self.win.go_member(pid, self.group, pr or None))
            self.members_box.addWidget(card)


class MemberPage(QWidget):
    """Страница участника с вкладками «Общие / Проверенные»."""

    def __init__(self, win):
        super().__init__()
        self.win = win
        self.pid = None
        self.data = None
        self.current_filter = None
        self._from_dt = None
        self._to_dt = None
        self._preset = "all"
        self._sort_desc = True
        self._built_for_pid = None
        self._last_seen_prev = None
        self._view = "all"
        self._checked = set()
        self._pending_practice = None
        self._data_sig = None
        self._gen = 0

        outer = QVBoxLayout(self)
        outer.setContentsMargins(0, 0, 0, 0)
        scroll = SmoothScrollArea()
        outer.addWidget(scroll)
        content = QWidget()
        content.setObjectName("Content")
        scroll.setWidget(content)
        self.lay = QVBoxLayout(content)
        self.lay.setContentsMargins(26, 22, 26, 32)
        self.lay.setSpacing(16)

        self.practice_combo = None
        self.preset_combo = None
        self.sort_combo = None
        self.dt_from = None
        self.dt_to = None
        self.summary_lbl = None
        self.reset_btn = None
        self.zip_btn = None
        self.tab_all = None
        self.tab_checked = None
        self.btn_mark_all = None
        self.list_box = None

    def _sub_key(self, s) -> str:
        return f"{s.get('practice_number', 0)}|{s.get('created_at', '')}"

    def _load_checked(self):
        self._checked = set()
        if not self.pid: return
        s = QSettings("StudyMaterials", "Admin")
        raw = s.value(f"checked_{self.pid}", "[]")
        try:
            arr = json.loads(raw) if isinstance(raw, str) else raw
            if isinstance(arr, list):
                self._checked = set(str(x) for x in arr)
        except Exception:
            self._checked = set()

    def _save_checked(self):
        if not self.pid: return
        s = QSettings("StudyMaterials", "Admin")
        s.setValue(f"checked_{self.pid}", json.dumps(sorted(self._checked)))

    def load(self, pid, practice=None):
        self.pid = pid
        self._gen += 1
        self.current_filter = None
        self._pending_practice = practice
        self._from_dt = None
        self._to_dt = None
        self._preset = "all"
        self._view = "all"
        self._built_for_pid = None
        self._data_sig = None
        self._load_checked()

        s = QSettings("StudyMaterials", "Admin")
        prev_iso = s.value(f"last_seen_{pid}")
        self._last_seen_prev = None
        if prev_iso:
            try:
                self._last_seen_prev = datetime.datetime.fromisoformat(str(prev_iso))
            except Exception:
                pass
        s.setValue(f"last_seen_{pid}", datetime.datetime.now().isoformat())

        self.refresh()

    def refresh(self, force=False):
        pid = self.pid
        gen = self._gen
        if self._built_for_pid != self.pid:
            self._show_loading()

        def fetch():
            if not pid:
                return None
            return api_get(f"/api/participants/{pid}")

        run_async(fetch, lambda data: self._on_data(gen, force, data))

    def _show_loading(self):
        clear_layout(self.lay)
        self.practice_combo = None
        self.preset_combo = None
        self.sort_combo = None
        self.dt_from = None
        self.dt_to = None
        self.summary_lbl = None
        self.reset_btn = None
        self.zip_btn = None
        self.tab_all = None
        self.tab_checked = None
        self.btn_mark_all = None
        self.list_box = None
        self.lay.addWidget(make_loading_row("Загрузка материалов…"))
        self.lay.addStretch(1)

    def _on_data(self, gen, force, data):
        if gen != self._gen:
            return
        sig = GroupsPage._signature(data)
        if (not force and sig == self._data_sig
                and self._built_for_pid == self.pid and self.data is not None):
            return
        self._data_sig = sig
        self.data = data
        if not data:
            clear_layout(self.lay)
            empty = QLabel("Не удалось загрузить данные")
            empty.setObjectName("Empty")
            self.lay.addWidget(empty)
            self.lay.addStretch(1)
            self.practice_combo = None
            self.preset_combo = None
            self.sort_combo = None
            self.dt_from = None
            self.dt_to = None
            self.summary_lbl = None
            self.reset_btn = None
            self.zip_btn = None
            self.tab_all = None
            self.tab_checked = None
            self.btn_mark_all = None
            self.list_box = None
            self._built_for_pid = None
            return
        if self._built_for_pid != self.pid:
            self._build_all()
            self._built_for_pid = self.pid
        else:
            self._update_practice_items()
        self._apply_pending_practice()
        self._render_list()

    def _apply_pending_practice(self):
        practice = getattr(self, "_pending_practice", None)
        self._pending_practice = None
        if not practice or self.practice_combo is None:
            return
        idx = self.practice_combo.findData(practice)
        if idx < 0:
            self.win.toast.show_message(f"Практика {practice} не найдена", error=True, ms=1800)
            return
        self.practice_combo.blockSignals(True)
        self.practice_combo.setCurrentIndex(idx)
        self.practice_combo.blockSignals(False)
        self.current_filter = practice

    def _build_all(self):
        clear_layout(self.lay)
        d = self.data

        card, v = new_card(shadow=False)
        title = CopyLabel(
            f'{d["last_name"]} {d["first_name"]}',
            on_copy=lambda t: self.win.toast.show_message(f"Скопировано: {t[:40]}", ms=1200),
        )
        title.setObjectName("Title")
        sub = QLabel(f'{d["group_name"]} · {d["total_files"]} {plural(d["total_files"], "файл", "файла", "файлов")} · '
                     f'{len(d["submissions"])} {plural(len(d["submissions"]), "отправка", "отправки", "отправок")}')
        sub.setObjectName("Subtitle")
        v.addWidget(title)
        v.addWidget(sub)

        filters = QHBoxLayout()
        filters.setSpacing(12)

        pbox = QVBoxLayout()
        pbox.setSpacing(4)
        pbox.addWidget(self._field_label("Практика"))
        self.practice_combo = QComboBox()
        self.practice_combo.setMinimumWidth(190)
        self.practice_combo.currentIndexChanged.connect(self._on_practice_changed)
        pbox.addWidget(self.practice_combo)
        filters.addLayout(pbox)

        prbox = QVBoxLayout()
        prbox.setSpacing(4)
        prbox.addWidget(self._field_label("Период"))
        self.preset_combo = QComboBox()
        self.preset_combo.setMinimumWidth(170)
        self.preset_combo.addItem("Всё время", "all")
        self.preset_combo.addItem("За 24 часа", "24h")
        self.preset_combo.addItem("Сегодня", "today")
        self.preset_combo.addItem("7 дней", "7d")
        self.preset_combo.addItem("30 дней", "30d")
        self.preset_combo.addItem("С последнего визита", "since_last_visit")
        self.preset_combo.addItem("Свой диапазон", "custom")
        self.preset_combo.currentIndexChanged.connect(self._on_preset_changed)
        prbox.addWidget(self.preset_combo)
        filters.addLayout(prbox)

        fbox = QVBoxLayout()
        fbox.setSpacing(4)
        fbox.addWidget(self._field_label("С"))
        self.dt_from = QDateTimeEdit()
        self.dt_from.setCalendarPopup(True)
        self.dt_from.setDisplayFormat("dd.MM.yyyy HH:mm")
        self.dt_from.setMinimumWidth(160)
        self.dt_from.dateTimeChanged.connect(self._on_dt_changed)
        fbox.addWidget(self.dt_from)
        filters.addLayout(fbox)

        tbox = QVBoxLayout()
        tbox.setSpacing(4)
        tbox.addWidget(self._field_label("По"))
        self.dt_to = QDateTimeEdit()
        self.dt_to.setCalendarPopup(True)
        self.dt_to.setDisplayFormat("dd.MM.yyyy HH:mm")
        self.dt_to.setMinimumWidth(160)
        self.dt_to.dateTimeChanged.connect(self._on_dt_changed)
        tbox.addWidget(self.dt_to)
        filters.addLayout(tbox)

        sbox = QVBoxLayout()
        sbox.setSpacing(4)
        sbox.addWidget(self._field_label("Сортировка"))
        self.sort_combo = QComboBox()
        self.sort_combo.addItem("Новые сверху", "desc")
        self.sort_combo.addItem("Старые сверху", "asc")
        self.sort_combo.setMinimumWidth(150)
        self.sort_combo.currentIndexChanged.connect(self._on_sort_changed)
        sbox.addWidget(self.sort_combo)
        filters.addLayout(sbox)

        filters.addStretch(1)
        v.addLayout(filters)

        tabs_row = QHBoxLayout()
        tabs_row.setSpacing(8)
        seg = QFrame()
        seg.setObjectName("Segmented")
        seg_lay = QHBoxLayout(seg)
        seg_lay.setContentsMargins(2, 2, 2, 2)
        seg_lay.setSpacing(2)
        self.tab_all = QPushButton("Общие")
        self.tab_all.setObjectName("SegBtn")
        self.tab_all.setCursor(Qt.PointingHandCursor)
        self.tab_all.clicked.connect(lambda: self._set_view("all"))
        seg_lay.addWidget(self.tab_all)
        self.tab_checked = QPushButton("Проверенные")
        self.tab_checked.setObjectName("SegBtn")
        self.tab_checked.setCursor(Qt.PointingHandCursor)
        self.tab_checked.clicked.connect(lambda: self._set_view("checked"))
        seg_lay.addWidget(self.tab_checked)
        tabs_row.addWidget(seg)
        tabs_row.addStretch(1)

        self.btn_mark_all = QPushButton("Отметить все")
        self.btn_mark_all.setObjectName("CheckBtn")
        self.btn_mark_all.setCursor(Qt.PointingHandCursor)
        self.btn_mark_all.clicked.connect(self._mark_all_visible)
        tabs_row.addWidget(self.btn_mark_all)

        self.reset_btn = QPushButton("Сбросить")
        self.reset_btn.setObjectName("Ghost")
        self.reset_btn.setCursor(Qt.PointingHandCursor)
        self.reset_btn.clicked.connect(self._reset_filters)
        self.reset_btn.hide()
        tabs_row.addWidget(self.reset_btn)

        self.zip_btn = QPushButton("Скачать ZIP")
        self.zip_btn.setObjectName("Primary")
        self.zip_btn.setCursor(Qt.PointingHandCursor)
        self.zip_btn.clicked.connect(self._download_zip)
        tabs_row.addWidget(self.zip_btn)

        v.addLayout(tabs_row)

        self.summary_lbl = QLabel("")
        self.summary_lbl.setObjectName("FileMeta")
        v.addWidget(self.summary_lbl)

        self.lay.addWidget(card)

        self.list_box = QVBoxLayout()
        self.list_box.setSpacing(12)
        self.lay.addLayout(self.list_box)
        self.lay.addStretch(1)

        self._update_practice_items()
        self._apply_preset_values(emit=False)

    def _field_label(self, text: str) -> QLabel:
        lab = QLabel(text)
        lab.setObjectName("FieldLabel")
        return lab

    def _set_view(self, view):
        if self._view == view: return
        self._view = view
        self._render_list()

    def _practice_buckets(self):
        if not self.data: return []
        buckets = {}
        for s in self.data["submissions"]:
            n = s["practice_number"] or 0
            if n <= 0: continue
            dt = parse_dt(s["created_at"] or "")
            b = buckets.get(n)
            if b is None:
                b = {"count": 0, "first": dt, "last": dt}
                buckets[n] = b
            b["count"] += 1
            if dt is not None:
                if b["first"] is None or dt < b["first"]: b["first"] = dt
                if b["last"] is None or dt > b["last"]: b["last"] = dt
        return [(n, buckets[n]) for n in sorted(buckets)]

    def _fmt_short_dt(self, dt) -> str:
        if dt is None: return "—"
        now = datetime.datetime.now()
        if dt.date() == now.date(): return dt.strftime("%H:%M")
        if (now.date() - dt.date()).days == 1: return "вчера " + dt.strftime("%H:%M")
        if dt.year == now.year: return dt.strftime("%d.%m %H:%M")
        return dt.strftime("%d.%m.%y %H:%M")

    def _practice_item_label(self, n, b) -> str:
        first, cnt = b["first"], b["count"]
        if first is None: return f"Практика {n}"
        if cnt == 1: return f"Практика {n} · {self._fmt_short_dt(first)}"
        return f"Практика {n} · ×{cnt} · {self._fmt_short_dt(first)}"

    def _update_practice_items(self):
        if self.practice_combo is None or not self.data: return
        items = [(None, "Все практики")]
        for n, b in self._practice_buckets():
            items.append((n, self._practice_item_label(n, b)))
        existing = [(self.practice_combo.itemData(i), self.practice_combo.itemText(i))
                    for i in range(self.practice_combo.count())]
        if existing == items: return
        current = self.practice_combo.currentData()
        self.practice_combo.blockSignals(True)
        self.practice_combo.clear()
        for data, label in items:
            self.practice_combo.addItem(label, data)
        if current is None:
            self.practice_combo.setCurrentIndex(0)
        else:
            idx = self.practice_combo.findData(current)
            if idx >= 0:
                self.practice_combo.setCurrentIndex(idx)
            else:
                self.practice_combo.setCurrentIndex(0)
                self.current_filter = None
        self.practice_combo.blockSignals(False)

    def _on_practice_changed(self, _idx):
        if self.practice_combo is None: return
        self.current_filter = self.practice_combo.currentData()
        self._render_list()

    def _on_preset_changed(self, _idx):
        if self.preset_combo is None: return
        new_preset = self.preset_combo.currentData()
        if new_preset == "since_last_visit" and self._last_seen_prev is None:
            self.win.toast.show_message("Нет данных о предыдущем визите", error=True, ms=1800)
            self.preset_combo.blockSignals(True)
            idx = self.preset_combo.findData("all")
            if idx >= 0: self.preset_combo.setCurrentIndex(idx)
            self.preset_combo.blockSignals(False)
            return
        self._preset = new_preset
        self._apply_preset_values(emit=True)

    def _apply_preset_values(self, emit: bool):
        if self.dt_from is None or self.dt_to is None: return
        preset = self._preset
        self.dt_from.blockSignals(True)
        self.dt_to.blockSignals(True)
        if preset == "all":
            self._from_dt = None
            self._to_dt = None
            now = QDateTime.currentDateTime()
            self.dt_from.setDateTime(now.addDays(-7))
            self.dt_to.setDateTime(now)
            self.dt_from.setEnabled(False)
            self.dt_to.setEnabled(False)
        else:
            if preset == "24h":
                end = QDateTime.currentDateTime()
                start = end.addDays(-1)
            elif preset == "today":
                start = QDateTime(QDate.currentDate(), QTime(0, 0, 0))
                end = QDateTime(QDate.currentDate(), QTime(23, 59, 59))
            elif preset == "7d":
                start = QDateTime(QDate.currentDate().addDays(-6), QTime(0, 0, 0))
                end = QDateTime(QDate.currentDate(), QTime(23, 59, 59))
            elif preset == "30d":
                start = QDateTime(QDate.currentDate().addDays(-29), QTime(0, 0, 0))
                end = QDateTime(QDate.currentDate(), QTime(23, 59, 59))
            elif preset == "since_last_visit" and self._last_seen_prev is not None:
                ts_ms = int(self._last_seen_prev.timestamp() * 1000)
                start = QDateTime.fromMSecsSinceEpoch(ts_ms)
                end = QDateTime.currentDateTime()
            elif preset == "custom":
                if self.dt_from.isEnabled():
                    start = self.dt_from.dateTime()
                    end = self.dt_to.dateTime()
                else:
                    now = QDateTime.currentDateTime()
                    start = now.addDays(-7)
                    end = now
            else:
                now = QDateTime.currentDateTime()
                start = now
                end = now
            self.dt_from.setDateTime(start)
            self.dt_to.setDateTime(end)
            self.dt_from.setEnabled(True)
            self.dt_to.setEnabled(True)
            self._from_dt = start.toPython()
            self._to_dt = end.toPython()
        self.dt_from.blockSignals(False)
        self.dt_to.blockSignals(False)
        if emit: self._render_list()

    def _on_dt_changed(self, _dt):
        if self.dt_from is None or self.dt_to is None: return
        if self.preset_combo is not None:
            idx = self.preset_combo.findData("custom")
            if idx >= 0 and self.preset_combo.currentIndex() != idx:
                self.preset_combo.blockSignals(True)
                self.preset_combo.setCurrentIndex(idx)
                self.preset_combo.blockSignals(False)
                self._preset = "custom"
        self._from_dt = self.dt_from.dateTime().toPython() if self.dt_from.isEnabled() else None
        self._to_dt = self.dt_to.dateTime().toPython() if self.dt_to.isEnabled() else None
        self._render_list()

    def _on_sort_changed(self, _idx):
        if self.sort_combo is None: return
        self._sort_desc = (self.sort_combo.currentData() == "desc")
        self._render_list()

    def _reset_filters(self):
        self.current_filter = None
        if self.practice_combo is not None:
            self.practice_combo.blockSignals(True)
            self.practice_combo.setCurrentIndex(0)
            self.practice_combo.blockSignals(False)
        if self.preset_combo is not None:
            idx = self.preset_combo.findData("all")
            if idx >= 0:
                self.preset_combo.blockSignals(True)
                self.preset_combo.setCurrentIndex(idx)
                self.preset_combo.blockSignals(False)
                self._preset = "all"
        self._apply_preset_values(emit=False)
        self._render_list()

    def _apply_filters(self, subs):
        out = []
        for s in subs:
            if self.current_filter is not None and s["practice_number"] != self.current_filter:
                continue
            if self._from_dt is not None or self._to_dt is not None:
                dt = parse_dt(s["created_at"] or "")
                if dt is None: continue
                if self._from_dt is not None and dt < self._from_dt: continue
                if self._to_dt is not None and dt > self._to_dt: continue
            out.append(s)
        return out

    def _sorted(self, subs):
        def _key(s):
            return parse_dt(s["created_at"] or "") or datetime.datetime.min

        return sorted(subs, key=_key, reverse=self._sort_desc)

    def _visible_subs(self):
        if not self.data: return []
        filtered = self._apply_filters(self.data["submissions"])
        out = [s for s in filtered if (self._sub_key(s) in self._checked) == (self._view == "checked")]
        return self._sorted(out)

    def _toggle_checked(self, s, checked: bool):
        key = self._sub_key(s)
        if checked:
            self._checked.add(key)
        else:
            self._checked.discard(key)
        self._save_checked()
        self._render_list()
        self.win.toast.show_message("✓ Проверено" if checked else "↺ Возвращено в общие", ms=1100)

    def _mark_all_visible(self):
        if self._view != "all" or not self.data: return
        visible = self._apply_filters(self.data["submissions"])
        added = 0
        for s in visible:
            key = self._sub_key(s)
            if key not in self._checked:
                self._checked.add(key)
                added += 1
        if not added:
            self.win.toast.show_message("Нечего отмечать", ms=1200)
            return
        self._save_checked()
        self._render_list()
        self.win.toast.show_message(f"Отмечено: {added}", ms=1400)

    def _render_list(self):
        if self.list_box is None or not self.data: return
        clear_layout(self.list_box)

        filtered = self._apply_filters(self.data["submissions"])
        unchecked = [s for s in filtered if self._sub_key(s) not in self._checked]
        checked = [s for s in filtered if self._sub_key(s) in self._checked]

        if self.tab_all is not None:
            self.tab_all.setText(f"Общие ({len(unchecked)})")
            self.tab_checked.setText(f"Проверенные ({len(checked)})")
            for btn, active in ((self.tab_all, self._view == "all"), (self.tab_checked, self._view == "checked")):
                if bool(btn.property("active")) != active:
                    btn.setProperty("active", active)
                    btn.style().unpolish(btn)
                    btn.style().polish(btn)

        visible = self._visible_subs()

        if self.summary_lbl is not None:
            if visible:
                total_files = sum(len(s["files"]) for s in visible)
                total_size = sum(sum((f.get("size") or 0) for f in s["files"]) for s in visible)
                self.summary_lbl.setText(
                    f"{len(visible)} {plural(len(visible), 'отправка', 'отправки', 'отправок')} · "
                    f"{total_files} {plural(total_files, 'файл', 'файла', 'файлов')} · "
                    f"{format_size(total_size)}"
                )
            else:
                self.summary_lbl.setText("")

        has_filter = (self.current_filter is not None or self._from_dt is not None or self._to_dt is not None)
        if self.reset_btn is not None:
            self.reset_btn.setVisible(has_filter)
        if self.zip_btn is not None:
            self.zip_btn.setEnabled(bool(visible))
        if self.btn_mark_all is not None:
            self.btn_mark_all.setVisible(self._view == "all" and bool(visible))

        if not visible:
            if self._view == "checked":
                msg = "Проверенных нет по заданным фильтрам" if has_filter else "Проверенных отправок нет"
            else:
                if not filtered:
                    msg = "Нет отправок по заданным фильтрам" if has_filter else "Отправок нет"
                elif checked and not unchecked:
                    msg = "Все отправки проверены ✓"
                else:
                    msg = "Нет отправок"
            empty = QLabel(msg)
            empty.setObjectName("Empty")
            self.list_box.addWidget(empty)
            return

        for s in visible:
            card, v = new_card(shadow=False)
            head = QHBoxLayout()
            date_lab = QLabel(practice_label(s["practice_number"]))
            date_lab.setObjectName("CardTitle")
            time_lab = QLabel(human_dt(s["created_at"]))
            time_lab.setObjectName("FileMeta")
            time_lab.setToolTip(s["created_at"] or "")
            head.addWidget(date_lab)
            head.addStretch(1)
            head.addWidget(time_lab)

            is_checked_view = self._view == "checked"
            toggle = QPushButton("↺ Вернуть" if is_checked_view else "✓ Проверено")
            toggle.setObjectName("CheckBtn")
            toggle.setCursor(Qt.PointingHandCursor)
            toggle.clicked.connect(lambda _=False, s=s, c=not is_checked_view: self._toggle_checked(s, c))
            head.addWidget(toggle)
            v.addLayout(head)

            comment = (s["comment"] or "").strip()
            if comment:
                c = QLabel(comment)
                c.setWordWrap(True)
                c.setObjectName("FileMeta")
                v.addWidget(c)
            for f in s["files"]:
                v.addWidget(self._file_row(f))
            self.list_box.addWidget(card)

    def _file_row(self, f):
        row = QFrame()
        row.setObjectName("FileRow")
        h = QHBoxLayout(row)
        h.setContentsMargins(12, 10, 12, 10)
        h.setSpacing(12)
        h.addWidget(badge_for(f["extension"] or ""))
        col = QVBoxLayout()
        col.setSpacing(1)
        name = CopyLabel(
            f["original_name"],
            on_copy=lambda t: self.win.toast.show_message(f"Скопировано: {t[:40]}", ms=1200),
        )
        name.setObjectName("FileName")
        meta = QLabel(f'{(f["extension"] or "file").upper()} · {format_size(f["size"])}')
        meta.setObjectName("FileMeta")
        col.addWidget(name)
        col.addWidget(meta)
        h.addLayout(col, 1)
        open_btn = QPushButton("Открыть")
        open_btn.setObjectName("Ghost")
        open_btn.clicked.connect(lambda: self.open_external(f["id"], f["original_name"]))
        view_btn = QPushButton("Просмотр")
        view_btn.setObjectName("Ghost")
        view_btn.clicked.connect(lambda: self.preview(f["id"], f["original_name"]))
        save_btn = QPushButton("Сохранить")
        save_btn.setObjectName("Ghost")
        save_btn.clicked.connect(lambda: self.save_copy(f["id"], f["original_name"]))
        for b in (open_btn, view_btn, save_btn): b.setCursor(Qt.PointingHandCursor); h.addWidget(b)
        return row

    def _download_zip(self):
        if not self.data: return
        subs = self._visible_subs()
        files = [f for s in subs for f in s["files"]]
        if not files:
            self.win.toast.show_message("Нет файлов для скачивания", error=True, ms=1800)
            return
        name_hint = f'{self.data["last_name"]}_{self.data["first_name"]}'
        if self._view == "checked":
            name_hint += "_проверенные"
        if self.current_filter is not None:
            name_hint += f'_практика{self.current_filter}'
        dest, _ = QFileDialog.getSaveFileName(
            self.win, "Сохранить ZIP",
            str(Path.home() / f"{name_hint}.zip"),
            "ZIP-архив (*.zip)",
        )
        if not dest: return

        self.win.toast.show_message(f"Скачиваю {len(files)} файл(ов)…", ms=60000)

        def build():
            try:
                seen = set()
                with zipfile.ZipFile(dest, "w", zipfile.ZIP_DEFLATED) as zf:
                    for f in files:
                        path = download_file(f["id"], f["original_name"])
                        arcname = f["original_name"]
                        if arcname in seen:
                            base = Path(arcname).stem
                            ext = Path(arcname).suffix
                            n = 2
                            while f"{base}_{n}{ext}" in seen: n += 1
                            arcname = f"{base}_{n}{ext}"
                        seen.add(arcname)
                        zf.write(path, arcname)
                return None
            except Exception as e:
                return str(e)

        def on_done(err):
            if err:
                self.win.toast.show_message(f"Ошибка ZIP: {err}", error=True)
            else:
                self.win.toast.show_message(f"ZIP сохранён: {Path(dest).name}", ms=3000)

        run_async(build, on_done)

    def _get_file(self, fid, orig, on_done):
        def fetch():
            try:
                return download_file(fid, orig)
            except Exception as e:
                return ("error", str(e))

        def cb(result):
            if isinstance(result, tuple) and result and result[0] == "error":
                self.win.toast.show_message(f"Ошибка скачивания: {result[1]}", error=True)
                return
            on_done(result)

        run_async(fetch, cb)

    def open_external(self, fid, orig):
        self._get_file(fid, orig,
                       lambda path: QDesktopServices.openUrl(QUrl.fromLocalFile(str(path))) if path else None)

    def preview(self, fid, orig):
        self._get_file(fid, orig, lambda path: PreviewDialog(path, self.win).exec() if path else None)

    def save_copy(self, fid, orig):
        def got(path):
            if not path: return
            dest, _ = QFileDialog.getSaveFileName(self.win, "Сохранить копию файла", str(Path.home() / orig))
            if dest:
                try:
                    shutil.copy2(path, dest)
                    self.win.toast.show_message("Копия сохранена")
                except Exception as e:
                    self.win.toast.show_message(f"Ошибка: {e}", error=True)

        self._get_file(fid, orig, got)


class AdminWindow(QMainWindow):
    def __init__(self):
        super().__init__()
        self.setWindowTitle("Учебные материалы — админ-панель")
        self.setWindowFlags(Qt.Window | Qt.FramelessWindowHint)
        self.setAttribute(Qt.WA_TranslucentBackground, True)
        self.resize(1150, 860)
        self.setMinimumSize(900, 640)
        self.theme = load_theme()
        self.current_group = ""
        self.current_pid = None

        self._build_ui()
        self._apply_theme()
        self.toast = Toast(self)
        self.resizer = FramelessResizer(self)
        self._press_animator = ButtonPressAnimator(QApplication.instance())

        s = QSettings("StudyMaterials", "Admin")
        geo = s.value("geometry")
        if geo:
            try:
                self.restoreGeometry(geo)
            except Exception:
                pass

        self.go_groups()
        self.timer = QTimer(self)
        self.timer.timeout.connect(self.auto_refresh)
        self.timer.start(15000)

    def _save_state(self):
        s = QSettings("StudyMaterials", "Admin")
        try:
            s.setValue("geometry", self.saveGeometry())
        except Exception:
            pass

    def closeEvent(self, e):
        self._save_state()
        super().closeEvent(e)

    def auto_refresh(self, force=False):
        if not force and (not self.isActiveWindow() or self.isMinimized()):
            return
        server = get_server_cached()
        cur = self.stack.currentWidget()
        if cur is self.p_groups:
            base = "Выберите группу"
        elif cur is self.p_group:
            base = "Участники"
        elif cur is self.p_member and self.p_member.current_filter:
            base = f"{self.current_group} · Практика {self.p_member.current_filter}"
        else:
            base = self.current_group or ""
        if server:
            self.subtitle_lbl.setText(f"{base} · {server}" if base else server)
        else:
            self.subtitle_lbl.setText("⚠ Нет связи с сервером")

        if cur is self.p_groups:
            self.p_groups.refresh(force)
        elif cur is self.p_group:
            self.p_group.refresh(force)
        elif cur is self.p_member:
            self.p_member.refresh(force)

    def _build_ui(self):
        root = QWidget()
        root.setObjectName("Root")
        self.setCentralWidget(root)
        self.aurora = AuroraBackground(root)
        self.aurora.setGeometry(root.rect())
        self.aurora.show()
        v = QVBoxLayout(root)
        v.setContentsMargins(1, 1, 1, 1)
        v.setSpacing(0)
        header = TitleBar(self)
        header.setFixedHeight(52)
        h = QHBoxLayout(header)
        h.setContentsMargins(13, 0, 8, 0)
        h.setSpacing(8)

        self.back_btn = QPushButton("‹ Назад")
        self.back_btn.setObjectName("Ghost")
        self.back_btn.setCursor(Qt.PointingHandCursor)
        self.back_btn.clicked.connect(self.go_back)
        self.back_btn.hide()
        h.addWidget(self.back_btn)

        titles = QVBoxLayout()
        titles.setSpacing(0)
        self.title_lbl = QLabel("Учебные группы")
        self.title_lbl.setObjectName("HeaderTitle")
        self.subtitle_lbl = QLabel("Выберите группу для просмотра")
        self.subtitle_lbl.setObjectName("HeaderSub")
        titles.addWidget(self.title_lbl)
        titles.addWidget(self.subtitle_lbl)
        h.addLayout(titles)

        h.addStretch(1)

        self.refresh_btn = VectorIconButton("refresh")
        self.refresh_btn.setToolTip("Обновить")
        self.refresh_btn.clicked.connect(self.manual_refresh)
        h.addWidget(self.refresh_btn)

        self.theme_btn = VectorIconButton("moon" if self.theme == "dark" else "sun")
        self.theme_btn.setToolTip("Сменить тему")
        self.theme_btn.clicked.connect(self._toggle_theme)
        h.addWidget(self.theme_btn)

        h.addSpacing(10)

        self.win_controls = WindowControls(self)
        h.addWidget(self.win_controls)

        v.addWidget(header)
        self.stack = QStackedWidget()
        v.addWidget(self.stack, 1)
        self.p_groups = GroupsPage(self)
        self.p_group = GroupPage(self)
        self.p_member = MemberPage(self)
        self.stack.addWidget(self.p_groups)
        self.stack.addWidget(self.p_group)
        self.stack.addWidget(self.p_member)
        self.aurora.lower()

    def manual_refresh(self):
        def on_server(_server):
            self.auto_refresh(force=True)
            self.toast.show_message("Обновлено", ms=1000)

        run_async(lambda: get_server(force=True), on_server)

    def _apply_theme(self):
        app = QApplication.instance()
        if app:
            app.setStyleSheet(build_qss(self.theme == "dark"))
        if hasattr(self, "aurora"):
            self.aurora.set_dark(self.theme == "dark")
        if hasattr(self, "win_controls"):
            self.win_controls.set_dark(self.theme == "dark")
        if hasattr(self, "refresh_btn"):
            self.refresh_btn.set_dark(self.theme == "dark")
        if hasattr(self, "theme_btn"):
            self.theme_btn.set_dark(self.theme == "dark")
            self.theme_btn.set_icon_type("moon" if self.theme == "dark" else "sun")

    def _toggle_theme(self):
        self.theme = "dark" if self.theme == "light" else "light"
        save_theme(self.theme)
        self._apply_theme()

    def go_groups(self):
        self.stack.setCurrentWidget(self.p_groups)
        self.back_btn.hide()
        self.title_lbl.setText("Учебные группы")
        self.subtitle_lbl.setText("Выберите группу")
        self.p_groups.refresh()
        fade_in(self.p_groups)

    def go_group(self, group, reset=True):
        self.current_group = group
        self.stack.setCurrentWidget(self.p_group)
        self.back_btn.show()
        self.title_lbl.setText(group)
        self.subtitle_lbl.setText("Участники")
        self.p_group.load(group, reset)
        fade_in(self.p_group)

    def go_member(self, pid, group, practice=None):
        self.current_group = group
        self.current_pid = pid
        self.stack.setCurrentWidget(self.p_member)
        self.back_btn.show()
        self.title_lbl.setText("Материалы")
        self.subtitle_lbl.setText(f"{group} · Практика {practice}" if practice else group)
        self.p_member.load(pid, practice)
        fade_in(self.p_member)

    def go_back(self):
        if self.stack.currentWidget() is self.p_member:
            self.go_group(self.current_group, reset=False)
        elif self.stack.currentWidget() is self.p_group:
            self.go_groups()

    def changeEvent(self, e):
        if e.type() == QEvent.WindowStateChange:
            maximized = self.isMaximized()
            root = self.centralWidget()
            if root is not None:
                root.setProperty("maximized", maximized)
                root.style().unpolish(root)
                root.style().polish(root)
            toolbar = self.findChild(QFrame, "Toolbar")
            if toolbar is not None:
                toolbar.setProperty("maximized", maximized)
                toolbar.style().unpolish(toolbar)
                toolbar.style().polish(toolbar)
            if hasattr(self, "aurora"):
                self.aurora.set_rounded(not maximized)
        super().changeEvent(e)

    def resizeEvent(self, e):
        super().resizeEvent(e)
        root = self.centralWidget()
        if root is not None and hasattr(self, "aurora"):
            self.aurora.setGeometry(root.rect())
        if hasattr(self, "toast") and self.toast.isVisible(): self.toast._place()


def main():
    app = QApplication(sys.argv)
    app.setStyle("Fusion")
    window = AdminWindow()
    window.show()
    sys.exit(app.exec())


if __name__ == "__main__":
    main()