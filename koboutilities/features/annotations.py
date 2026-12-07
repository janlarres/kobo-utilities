from __future__ import annotations

import json
import os
import shutil
from typing import TYPE_CHECKING, Any, cast

from calibre.ebooks.metadata import authors_to_string
from calibre.gui2 import choose_dir, error_dialog, info_dialog
from calibre.gui2.dialogs.message_box import ViewLog
from calibre.utils.filenames import sanitize_file_name
from qt.core import (
    QDialogButtonBox,
    QGridLayout,
    QLabel,
    QLineEdit,
    QModelIndex,
    QPushButton,
    QVBoxLayout,
)

from .. import config as cfg
from .. import utils
from ..constants import BOOK_CONTENTTYPE, GUI_NAME
from ..dialogs import ImageTitleLayout, PluginDialog
from ..utils import debug

if TYPE_CHECKING:
    from calibre.devices.kobo.books import Book
    from calibre.gui2 import ui
    from qt.core import QWidget

    from ..config import KoboDevice
    from ..utils import Dispatcher, LoadResources

load_translations()


def getAnnotationForSelected(
    device: KoboDevice,
    gui: ui.Main,
    dispatcher: Dispatcher,
    load_resources: LoadResources,
) -> None:
    del dispatcher, load_resources
    current_view = gui.current_view()
    if current_view is None or len(current_view.selectionModel().selectedRows()) == 0:
        return

    _getAnnotationForSelected(device, gui)


def _getAnnotationForSelected(device: KoboDevice, gui: ui.Main) -> None:
    # Generate a path_map from selected ids
    def get_ids_from_selected_rows() -> list[int]:
        books_model = utils.get_library_model(gui)
        rows = gui.library_view.selectionModel().selectedRows()
        if not rows or len(rows) < 1:
            rows = range(books_model.rowCount(QModelIndex()))
        return list(map(books_model.id, rows))

    def get_formats(id_: int) -> list[str]:
        formats = db.formats(id_, index_is_id=True)
        if formats is None:
            return []
        return [fmt.lower() for fmt in formats.split(",")]

    def generate_annotation_paths(
        ids: list[int],
    ) -> dict[int, dict[str, str | list[str]]]:
        # Generate path templates
        # Individual storage mount points scanned/resolved in driver.get_annotations()
        path_map = {}
        for id_ in ids:
            paths = utils.get_device_paths_from_id(id_, gui)
            debug("paths=", paths)
            if len(paths) > 0:
                the_path = paths[0]
                if len(paths) > 1 and (len(os.path.splitext(paths[0])) > 1):
                    # No extension - is kepub
                    the_path = paths[1]
                path_map[id_] = {"path": the_path, "fmts": get_formats(id_)}
        return path_map

    annotationText = []

    if gui.current_view() is not gui.library_view:
        error_dialog(
            gui,
            _("Use library only"),
            _("User annotations generated from main library only"),
            show=True,
        )
        return
    db = gui.current_db

    # Get the list of ids
    ids = get_ids_from_selected_rows()
    if not ids:
        error_dialog(
            gui,
            _("No books selected"),
            _("No books selected to fetch annotations from"),
            show=True,
        )
        return

    debug("ids=", ids)
    # Map ids to paths
    path_map = generate_annotation_paths(ids)
    debug("path_map=", path_map)
    if len(path_map) == 0:
        error_dialog(
            gui,
            _("No books on device selected"),
            _(
                "None of the books selected were on the device. Annotations can only be copied for books on the device."
            ),
            show=True,
        )
        return

    # Dispatch to the device get_annotations()
    debug("path_map=", path_map)
    bookmarked_books = device.driver.get_annotations(path_map)
    debug("bookmarked_books=", bookmarked_books)

    for id_ in bookmarked_books:
        bm = device.driver.UserAnnotation(
            bookmarked_books[id_][0], bookmarked_books[id_][1]
        )

        mi = db.get_metadata(id_, index_is_id=True)

        user_notes_soup = device.driver.generate_annotation_html(bm.value)
        book_heading = "<b>%(title)s</b> by <b>%(author)s</b>" % {
            "title": mi.title,
            "author": authors_to_string(mi.authors),
        }
        bookmark_html = str(user_notes_soup.div)
        debug("bookmark_html:", bookmark_html)
        annotationText.append(book_heading + bookmark_html)

    d = ViewLog("Kobo Touch Annotation", "\n<hr/>\n".join(annotationText), parent=gui)
    d.exec()


def backup_annotation_files(
    device: KoboDevice,
    gui: ui.Main,
    dispatcher: Dispatcher,
    load_resources: LoadResources,
) -> None:
    del dispatcher, load_resources
    current_view = gui.current_view()
    if current_view is None or len(current_view.selectionModel().selectedRows()) == 0:
        return

    selectedIDs = utils.get_selected_ids(gui)

    if len(selectedIDs) == 0:
        return

    dlg = BackupAnnotationsOptionsDialog(gui)
    dlg.exec()
    if dlg.result() != dlg.DialogCode.Accepted:
        return

    dest_path = dlg.dest_path()
    debug("selectedIDs:", selectedIDs)
    books = utils.convert_calibre_ids_to_books(gui.current_db, selectedIDs)
    for book in books:
        device_book_paths = utils.get_device_paths_from_id(
            cast("int", book.calibre_id), gui
        )
        debug("device_book_paths:", device_book_paths)
        book.paths = device_book_paths
        book.contentIDs = [
            utils.contentid_from_path(device, path, BOOK_CONTENTTYPE)
            for path in device_book_paths
        ]

    debug("dest_path=", dest_path)
    annotations_found, no_annotations, count_books = _backup_annotation_files(
        device, books, dest_path
    )
    result_message = _(
        "Annotations backup summary:\n"
        "\tBooks with annotations={0}\n"
        "\tBooks without annotations={1}\n"
        "\tTotal books={2}"
    ).format(annotations_found, no_annotations, count_books)
    info_dialog(
        gui,
        _("Kobo Utilities") + _(" - Annotations backup"),
        result_message,
        show=True,
    )


def _get_annotations_from_db(
    device: KoboDevice, content_id: str
) -> list[dict[str, Any]]:
    """Read annotations from the device SQLite database."""
    bookmark_query = (
        "SELECT BookmarkID, ContentID,"
        " StartContainerPath, StartContainerChildIndex, StartOffset,"
        " EndContainerPath, EndContainerChildIndex, EndOffset,"
        " Text, Annotation, Type, Color,"
        " DateCreated, DateModified, ChapterProgress"
        " FROM Bookmark"
        " WHERE NOT Hidden AND VolumeID = ?"
        " ORDER BY ChapterProgress"
    )
    chapter_query = (
        "SELECT ContentID, Title, VolumeIndex"
        " FROM content"
        " WHERE ContentType = 899 AND BookID = ?"
        " ORDER BY VolumeIndex"
    )

    with utils.device_database_connection(device, use_row_factory=True) as connection:
        cursor = connection.cursor()

        chapter_map: dict[str, dict[str, Any]] = {}
        cursor.execute(chapter_query, (content_id,))
        for row in cursor:
            ch_id = row["ContentID"]
            base, sep, suffix = ch_id.rpartition("-")
            stripped = base if sep and suffix.isdigit() else ch_id
            chapter_map[stripped] = {
                "title": row["Title"],
                "index": row["VolumeIndex"],
            }

        annotations: list[dict[str, Any]] = []
        cursor.execute(bookmark_query, (content_id,))
        for row in cursor:
            bm_content_id = row["ContentID"]
            chapter = chapter_map.get(bm_content_id, {})

            _, sep, epub_section = bm_content_id.partition("!!")
            if not sep:
                epub_section = None

            annotations.append(
                {
                    "bookmark_id": row["BookmarkID"],
                    "epub_section": epub_section,
                    "start_path": row["StartContainerPath"],
                    "start_child_index": row["StartContainerChildIndex"],
                    "start_offset": row["StartOffset"],
                    "end_path": row["EndContainerPath"],
                    "end_child_index": row["EndContainerChildIndex"],
                    "end_offset": row["EndOffset"],
                    "text": row["Text"],
                    "annotation": row["Annotation"],
                    "type": row["Type"],
                    "color": row["Color"],
                    "date_created": row["DateCreated"],
                    "date_modified": row["DateModified"],
                    "chapter_progress": row["ChapterProgress"],
                    "chapter_title": chapter.get("title"),
                    "chapter_index": chapter.get("index"),
                }
            )

    return annotations


def _save_annotations_as_json(
    annotations: list[dict[str, Any]],
    book_title: str,
    backup_file: str,
) -> None:
    """Save annotations as a JSON file."""
    data = {
        "title": book_title,
        "annotation_count": len(annotations),
        "annotations": annotations,
    }
    with open(backup_file, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    debug("saved %d annotations to '%s'" % (len(annotations), backup_file))


def _make_backup_path(
    device: KoboDevice, dest_path: str, relative_path: str, ext: str
) -> str:
    """Build backup file path and create parent directories."""
    backup_file = cast(
        "str",
        device.driver.normalize_path(os.path.join(dest_path, relative_path + ext)),
    )
    debug("backup_file='%s'" % (backup_file))
    os.makedirs(os.path.dirname(backup_file), exist_ok=True)
    return backup_file


def _backup_markup_files(
    device: KoboDevice,
    annotations: list[dict[str, Any]],
    backup_dir: str,
) -> int:
    """Copy SVG and JPG files for markup (stylus drawing) annotations."""
    markups_dir = cast(
        "str", device.driver.normalize_path(device.path + ".kobo/markups/")
    )
    copied = 0
    for annot in annotations:
        if annot.get("type") != "markup":
            continue
        bookmark_id = annot["bookmark_id"]
        for ext in (".svg", ".jpg"):
            src = os.path.join(markups_dir, bookmark_id + ext)
            if os.path.exists(src):
                dst = os.path.join(backup_dir, bookmark_id + ext)
                shutil.copyfile(src, dst)
                debug("copied markup file '%s'" % (dst))
                copied += 1
    return copied


def _backup_annotation_files(device: KoboDevice, books: list[Book], dest_path: str):
    annotations_found = 0
    no_annotations = 0
    count_books = 0

    debug("device.path='%s'" % (device.path))
    annotations_dir = cast(
        "str",
        device.driver.normalize_path(device.path + "Digital Editions/Annotations/"),
    )
    annotations_ext = ".annot"

    for book in books:
        count_books += 1

        for book_path in cast("list[str]", book.paths):
            relative_path = book_path.replace(device.path, "")
            debug("title='%s' book_path='%s'" % (book.title, book_path))

            annotation_file = device.driver.normalize_path(
                annotations_dir + relative_path + annotations_ext
            )
            assert annotation_file is not None
            if os.path.exists(annotation_file):
                backup_file = _make_backup_path(
                    device, dest_path, relative_path, annotations_ext
                )
                shutil.copyfile(annotation_file, backup_file)
                annotations_found += 1
                continue

            content_id = utils.contentid_from_path(device, book_path, BOOK_CONTENTTYPE)
            debug("title='%s' contentID='%s'" % (book.title, content_id))
            annots = _get_annotations_from_db(device, content_id)
            if annots:
                backup_file = _make_backup_path(
                    device, dest_path, relative_path, ".json"
                )
                _save_annotations_as_json(annots, book.title, backup_file)
                _backup_markup_files(device, annots, os.path.dirname(backup_file))
                annotations_found += 1
            else:
                no_annotations += 1

    debug(
        "Backup summary: annotations_found=%d, no_annotations=%d, Total=%d"
        % (annotations_found, no_annotations, count_books)
    )

    return (annotations_found, no_annotations, count_books)


def backup_all_annotation_files(
    device: KoboDevice,
    gui: ui.Main,
    dispatcher: Dispatcher,
    load_resources: LoadResources,
) -> None:
    """Export annotations for all books on the device, including
    books not in the Calibre library."""
    del dispatcher, load_resources

    dlg = BackupAnnotationsOptionsDialog(gui)
    dlg.exec()
    if dlg.result() != dlg.DialogCode.Accepted:
        return

    dest_path = dlg.dest_path()
    annotations_found, count_books = _backup_all_annotation_files(device, dest_path)
    result_message = _(
        "Annotations backup summary (all device books):\n"
        "\tBooks with annotations={0}\n"
        "\tTotal books scanned={1}"
    ).format(annotations_found, count_books)
    info_dialog(
        gui,
        _("Kobo Utilities") + _(" - Annotations backup"),
        result_message,
        show=True,
    )


def _backup_all_annotation_files(device: KoboDevice, dest_path: str) -> tuple[int, int]:
    """Scan the device database for all books with annotations
    and export them, regardless of Calibre library presence."""
    all_books_query = (
        "SELECT c.ContentID, c.Title, c.Attribution,"
        " COUNT(b.BookmarkID) as cnt"
        " FROM content c"
        " JOIN Bookmark b ON b.VolumeID = c.ContentID"
        " AND NOT b.Hidden"
        " WHERE c.ContentType = 6"
        " GROUP BY c.ContentID"
    )

    annotations_found = 0
    count_books = 0

    with utils.device_database_connection(device, use_row_factory=True) as connection:
        cursor = connection.cursor()
        cursor.execute(all_books_query)
        books_with_annotations = list(cursor)

    for row in books_with_annotations:
        count_books += 1
        content_id = row["ContentID"]
        title = row["Title"] or "(unknown)"
        author = row["Attribution"] or "(unknown)"

        debug(
            "backup_all: title='%s' author='%s' contentID='%s'"
            % (title, author, content_id)
        )

        annots = _get_annotations_from_db(device, content_id)
        if not annots:
            continue

        safe_title = sanitize_file_name(title)[:100]
        safe_author = sanitize_file_name(author)[:50]
        relative_path = os.path.join(safe_author, safe_title + ".json")
        backup_file = _make_backup_path(device, dest_path, relative_path, "")
        _save_annotations_as_json(annots, title, backup_file)
        _backup_markup_files(device, annots, os.path.dirname(backup_file))
        annotations_found += 1

    debug(
        "Backup all summary: annotations_found=%d, Total=%d"
        % (annotations_found, count_books)
    )

    return (annotations_found, count_books)


class BackupAnnotationsOptionsDialog(PluginDialog):
    def __init__(self, parent: QWidget):
        super().__init__(
            parent,
            "kobo utilities plugin:backup annotation files settings dialog",
        )
        self.initialize_controls()

        self.dest_directory_edit.setText(
            cfg.plugin_prefs.backupAnnotations.dest_directory
        )
        # Cause our dialog size to be restored from prefs or created on first usage
        self.resize_dialog()

    def initialize_controls(self):
        self.setWindowTitle(GUI_NAME)
        layout = QVBoxLayout(self)
        self.setLayout(layout)
        title_layout = ImageTitleLayout(
            self,
            "images/icon.png",
            _("Back up annotations files"),
            "BackupAnnotations",
        )
        layout.addLayout(title_layout)
        options_layout = QGridLayout()
        layout.addLayout(options_layout)

        dest_directory_label = QLabel(_("Destination:"), self)
        dest_directory_label.setToolTip(
            _("Select the destination the annotations files are to be backed up in.")
        )
        self.dest_directory_edit = QLineEdit(self)
        self.dest_directory_edit.setMinimumSize(200, 0)
        dest_directory_label.setBuddy(self.dest_directory_edit)
        dest_pick_button = QPushButton(_("..."), self)
        dest_pick_button.setMaximumSize(24, 20)
        dest_pick_button.clicked.connect(self._get_dest_directory_name)
        options_layout.addWidget(dest_directory_label, 0, 0, 1, 1)
        options_layout.addWidget(self.dest_directory_edit, 0, 1, 1, 1)
        options_layout.addWidget(dest_pick_button, 0, 2, 1, 1)

        layout.addStretch(1)

        # Dialog buttons
        button_box = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel
        )
        button_box.accepted.connect(self.ok_clicked)
        button_box.rejected.connect(self.reject)
        layout.addWidget(button_box)

    def ok_clicked(self) -> None:
        if len(self.dest_directory_edit.text()) == 0:
            error_dialog(
                self,
                "No destination",
                "You must enter a destination directory to save the annotation files in",
                show=True,
                show_copy_button=False,
            )

        cfg.plugin_prefs.backupAnnotations.dest_directory = (
            self.dest_directory_edit.text()
        )
        self.accept()

    def dest_path(self):
        return self.dest_directory_edit.text()

    def _get_dest_directory_name(self):
        path = choose_dir(
            self,
            "back up annotations destination dialog",
            _("Choose destination directory"),
        )
        self.dest_directory_edit.setText(path)
