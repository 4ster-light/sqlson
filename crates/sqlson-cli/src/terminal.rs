//! Minimal interactive line editing for the REPL.
//!
//! The editor is deliberately small: cursor movement, history recall,
//! backspace/delete and tab completion. On Unix it switches the terminal to
//! raw mode only while reading a line, restoring the original settings on
//! every exit path. Non-terminal input keeps using plain line reads.

use std::io::{self, BufRead, Write};

use crate::completion;
use crate::history::History;

/// Result of reading one line from the REPL input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReadOutcome {
    /// A complete line, including its trailing newline when present.
    Line(String),
    /// The user cancelled the current line with Ctrl-C.
    Interrupted,
    /// End of input.
    Eof,
}

/// Editable line buffer with cursor, completion and history recall.
#[derive(Debug, Default)]
pub(crate) struct LineEditor {
    chars: Vec<char>,
    cursor: usize,
    history_index: Option<usize>,
    draft: String,
}

impl LineEditor {
    /// Creates an empty editor.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Creates an editor containing `text` with the cursor at the end.
    #[cfg(test)]
    pub(crate) fn from_text(text: &str) -> Self {
        let chars: Vec<char> = text.chars().collect();
        let cursor = chars.len();
        Self {
            chars,
            cursor,
            history_index: None,
            draft: String::new(),
        }
    }

    pub(crate) fn text(&self) -> String {
        self.chars.iter().collect()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.chars.is_empty()
    }

    fn char_len(&self) -> usize {
        self.chars.len()
    }

    fn cursor_position(&self) -> usize {
        self.cursor
    }

    pub(crate) fn insert(&mut self, ch: char) {
        self.chars.insert(self.cursor, ch);
        self.cursor += 1;
    }

    pub(crate) fn backspace(&mut self) {
        if self.cursor > 0 {
            self.cursor -= 1;
            self.chars.remove(self.cursor);
        }
    }

    pub(crate) fn delete(&mut self) {
        if self.cursor < self.chars.len() {
            self.chars.remove(self.cursor);
        }
    }

    pub(crate) fn move_left(&mut self) {
        self.cursor = self.cursor.saturating_sub(1);
    }

    pub(crate) fn move_right(&mut self) {
        if self.cursor < self.chars.len() {
            self.cursor += 1;
        }
    }

    pub(crate) fn move_home(&mut self) {
        self.cursor = 0;
    }

    pub(crate) fn move_end(&mut self) {
        self.cursor = self.chars.len();
    }

    pub(crate) fn clear(&mut self) {
        self.chars.clear();
        self.cursor = 0;
    }

    /// Replaces the current line with an older history entry.
    pub(crate) fn history_up(&mut self, history: &[String]) -> bool {
        if history.is_empty() {
            return false;
        }
        let next_index = match self.history_index {
            None => {
                self.draft = self.text();
                history.len() - 1
            }
            Some(0) => return false,
            Some(index) => index - 1,
        };
        self.history_index = Some(next_index);
        self.set_text(&history[next_index]);
        true
    }

    /// Moves forward through history, restoring the draft after the newest
    /// entry.
    pub(crate) fn history_down(&mut self, history: &[String]) -> bool {
        let Some(index) = self.history_index else {
            return false;
        };
        if index + 1 < history.len() {
            self.history_index = Some(index + 1);
            self.set_text(&history[index + 1]);
            return true;
        }
        self.history_index = None;
        let draft = self.draft.clone();
        self.set_text(&draft);
        true
    }

    fn set_text(&mut self, text: &str) {
        self.chars = text.chars().collect();
        self.cursor = self.chars.len();
    }

    /// Applies completion to the token before the cursor.
    ///
    /// Returns the candidate list when more than one match exists so the
    /// caller can display it; a single match (or an expanded common prefix) is
    /// applied directly.
    pub(crate) fn complete(&mut self, tables: &[String]) -> Option<Vec<String>> {
        let prefix: String = self.chars[..self.cursor].iter().collect();
        let completion = completion::complete(&prefix, tables);
        if completion.matches.is_empty() {
            return None;
        }
        let start_char = prefix[..completion.start].chars().count();
        let end_char = prefix[..completion.end].chars().count();
        if let Some(single) = completion.single() {
            let mut replacement = single.to_string();
            let at_space_or_end = self
                .chars
                .get(self.cursor)
                .is_none_or(|ch| ch.is_whitespace());
            if !single.starts_with('.') && at_space_or_end {
                replacement.push(' ');
            }
            self.replace_range(start_char, end_char, &replacement);
            return None;
        }
        let common = completion.common_prefix();
        if common.chars().count() > end_char - start_char {
            self.replace_range(start_char, end_char, &common);
        }
        Some(completion.matches)
    }

    fn replace_range(&mut self, start: usize, end: usize, replacement: &str) {
        let replacement: Vec<char> = replacement.chars().collect();
        let new_len = replacement.len();
        self.chars.splice(start..end, replacement);
        self.cursor = start + new_len;
    }
}

/// Reads one line interactively, enabling raw-mode editing when possible.
pub(crate) fn read_line(
    input: &mut dyn BufRead,
    prompt: &str,
    out: &mut dyn Write,
    history: &History,
    tables: &[String],
) -> io::Result<ReadOutcome> {
    #[cfg(unix)]
    {
        read_line_raw(input, prompt, out, history, tables)
    }
    #[cfg(not(unix))]
    {
        let _ = (history, tables);
        read_line_buffered(input, prompt, out)
    }
}

fn read_line_buffered(
    input: &mut dyn BufRead,
    prompt: &str,
    out: &mut dyn Write,
) -> io::Result<ReadOutcome> {
    write!(out, "{prompt}")?;
    out.flush()?;
    let mut line = String::new();
    if input.read_line(&mut line)? == 0 {
        Ok(ReadOutcome::Eof)
    } else {
        Ok(ReadOutcome::Line(line))
    }
}

#[cfg(unix)]
fn read_line_raw(
    input: &mut dyn BufRead,
    prompt: &str,
    out: &mut dyn Write,
    history: &History,
    tables: &[String],
) -> io::Result<ReadOutcome> {
    let _raw = match RawMode::enter() {
        Ok(raw) => raw,
        Err(_) => return read_line_buffered(input, prompt, out),
    };
    let mut editor = LineEditor::new();
    redraw(out, prompt, &editor)?;
    loop {
        let Some(byte) = read_byte(input)? else {
            let text = editor.text();
            writeln!(out)?;
            out.flush()?;
            if editor.is_empty() {
                return Ok(ReadOutcome::Eof);
            }
            return Ok(ReadOutcome::Line(format!("{text}\n")));
        };
        match byte {
            b'\r' | b'\n' => {
                let text = editor.text();
                writeln!(out)?;
                out.flush()?;
                return Ok(ReadOutcome::Line(format!("{text}\n")));
            }
            0x03 => {
                writeln!(out, "^C")?;
                out.flush()?;
                return Ok(ReadOutcome::Interrupted);
            }
            0x04 => {
                if editor.is_empty() {
                    writeln!(out)?;
                    out.flush()?;
                    return Ok(ReadOutcome::Eof);
                }
                editor.delete();
                redraw(out, prompt, &editor)?;
            }
            0x7f | 0x08 => {
                editor.backspace();
                redraw(out, prompt, &editor)?;
            }
            b'\t' => {
                if let Some(matches) = editor.complete(tables) {
                    write!(out, "\n{}\n", matches.join("  "))?;
                }
                redraw(out, prompt, &editor)?;
            }
            0x1b => {
                handle_escape(input, &mut editor, history)?;
                redraw(out, prompt, &editor)?;
            }
            0x01 => {
                editor.move_home();
                redraw(out, prompt, &editor)?;
            }
            0x05 => {
                editor.move_end();
                redraw(out, prompt, &editor)?;
            }
            0x15 => {
                editor.clear();
                redraw(out, prompt, &editor)?;
            }
            byte if byte < 0x20 => {}
            first => {
                if let Some(ch) = read_utf8_char(input, first)? {
                    editor.insert(ch);
                }
                redraw(out, prompt, &editor)?;
            }
        }
    }
}

#[cfg(unix)]
fn handle_escape(
    input: &mut dyn BufRead,
    editor: &mut LineEditor,
    history: &History,
) -> io::Result<()> {
    let Some(next) = read_byte(input)? else {
        return Ok(());
    };
    match next {
        b'[' => {
            const MAX_CSI_PARAMS: usize = 32;
            let mut params = Vec::new();
            while let Some(byte) = read_byte(input)? {
                if (0x40..=0x7e).contains(&byte) {
                    match byte {
                        b'A' => {
                            editor.history_up(history.entries());
                        }
                        b'B' => {
                            editor.history_down(history.entries());
                        }
                        b'C' => editor.move_right(),
                        b'D' => editor.move_left(),
                        b'H' => editor.move_home(),
                        b'F' => editor.move_end(),
                        b'~' => match params.as_slice() {
                            [b'1'] | [b'7'] => editor.move_home(),
                            [b'4'] | [b'8'] => editor.move_end(),
                            [b'3'] => editor.delete(),
                            _ => {}
                        },
                        _ => {}
                    }
                    break;
                }
                if params.len() < MAX_CSI_PARAMS {
                    params.push(byte);
                }
            }
        }
        b'O' => {
            if let Some(byte) = read_byte(input)? {
                match byte {
                    b'A' => {
                        editor.history_up(history.entries());
                    }
                    b'B' => {
                        editor.history_down(history.entries());
                    }
                    b'C' => editor.move_right(),
                    b'D' => editor.move_left(),
                    b'H' => editor.move_home(),
                    b'F' => editor.move_end(),
                    _ => {}
                }
            }
        }
        _ => {}
    }
    Ok(())
}

#[cfg(unix)]
fn redraw(out: &mut dyn Write, prompt: &str, editor: &LineEditor) -> io::Result<()> {
    write!(out, "\r{prompt}{}\x1b[K", editor.text())?;
    let back = editor.char_len() - editor.cursor_position();
    if back > 0 {
        write!(out, "\x1b[{back}D")?;
    }
    out.flush()
}

#[cfg(unix)]
fn read_byte(input: &mut dyn BufRead) -> io::Result<Option<u8>> {
    let mut byte = [0u8; 1];
    loop {
        match input.read(&mut byte) {
            Ok(0) => return Ok(None),
            Ok(_) => return Ok(Some(byte[0])),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
}

#[cfg(unix)]
fn read_utf8_char(input: &mut dyn BufRead, first: u8) -> io::Result<Option<char>> {
    let width = match first {
        0x00..=0x7f => 1,
        0xc2..=0xdf => 2,
        0xe0..=0xef => 3,
        0xf0..=0xf4 => 4,
        _ => return Ok(None),
    };
    if width == 1 {
        return Ok(Some(char::from(first)));
    }
    let mut bytes = vec![first];
    for _ in 1..width {
        let Some(next) = read_byte(input)? else {
            return Ok(None);
        };
        bytes.push(next);
    }
    Ok(std::str::from_utf8(&bytes)
        .ok()
        .and_then(|text| text.chars().next()))
}

#[cfg(unix)]
mod raw_mode {
    use std::io;
    use std::mem::MaybeUninit;

    /// Restores terminal settings when dropped.
    #[derive(Debug)]
    pub(super) struct RawMode {
        original: libc::termios,
    }

    impl RawMode {
        #[allow(unsafe_code)]
        pub(super) fn enter() -> io::Result<Self> {
            let mut original = MaybeUninit::<libc::termios>::uninit();
            // SAFETY: `original` points to valid writable memory and stdin is
            // a valid file descriptor; tcgetattr initializes the termios
            // structure when it returns 0.
            let status = unsafe { libc::tcgetattr(libc::STDIN_FILENO, original.as_mut_ptr()) };
            if status != 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: tcgetattr returned success, so `original` is initialized.
            let original = unsafe { original.assume_init() };
            let mut raw = original;
            raw.c_lflag &= !(libc::ICANON | libc::ECHO | libc::ISIG | libc::IEXTEN);
            raw.c_iflag &= !(libc::IXON | libc::ICRNL | libc::BRKINT | libc::INPCK | libc::ISTRIP);
            raw.c_cc[libc::VMIN] = 1;
            raw.c_cc[libc::VTIME] = 0;
            // SAFETY: `raw` is an initialized termios structure for stdin.
            let status = unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &raw) };
            if status != 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(Self { original })
        }
    }

    impl Drop for RawMode {
        #[allow(unsafe_code)]
        fn drop(&mut self) {
            // SAFETY: `self.original` was obtained from tcgetattr for stdin and
            // remains valid for the lifetime of this guard.
            let _ = unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &self.original) };
        }
    }
}

#[cfg(unix)]
use raw_mode::RawMode;

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn edits_text_with_cursor_movement() {
        let mut editor = LineEditor::from_text("SELCT");
        editor.move_left();
        editor.move_left();
        editor.insert('E');
        assert_eq!(editor.text(), "SELECT");
        editor.move_home();
        editor.delete();
        assert_eq!(editor.text(), "ELECT");
        editor.backspace();
        assert_eq!(editor.text(), "ELECT");
        editor.clear();
        assert!(editor.is_empty());
    }

    #[test]
    fn completes_keyword_and_table_with_trailing_space() {
        let mut editor = LineEditor::from_text("sel");
        assert!(editor.complete(&[]).is_none());
        assert_eq!(editor.text(), "SELECT ");

        let tables = vec!["sales".to_string()];
        let mut editor = LineEditor::from_text("SELECT * FROM sa");
        assert!(editor.complete(&tables).is_none());
        assert_eq!(editor.text(), "SELECT * FROM sales ");

        let mut editor = LineEditor::from_text(".mo");
        assert!(editor.complete(&[]).is_none());
        assert_eq!(editor.text(), ".mode");
    }

    #[test]
    fn expands_common_prefix_and_returns_candidates() {
        let tables = vec!["sales".to_string(), "sale_items".to_string()];
        let mut editor = LineEditor::from_text("SELECT * FROM sal");
        let matches = editor.complete(&tables).unwrap();
        assert_eq!(matches, ["sale_items", "sales"]);
        assert_eq!(editor.text(), "SELECT * FROM sale");
    }

    #[test]
    fn navigates_history_and_restores_draft() {
        let history = vec!["SELECT 1;".to_string(), "SELECT 2;".to_string()];
        let mut editor = LineEditor::from_text("SELECT 3");
        assert!(editor.history_up(&history));
        assert_eq!(editor.text(), "SELECT 2;");
        assert!(editor.history_up(&history));
        assert_eq!(editor.text(), "SELECT 1;");
        assert!(!editor.history_up(&history));
        assert!(editor.history_down(&history));
        assert_eq!(editor.text(), "SELECT 2;");
        assert!(editor.history_down(&history));
        assert_eq!(editor.text(), "SELECT 3");
        assert!(!editor.history_down(&history));
    }
}
