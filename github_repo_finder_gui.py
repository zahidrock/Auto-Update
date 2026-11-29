import sys
import json
import urllib.request
import urllib.parse
import urllib.error
import threading
import webbrowser
import tkinter as tk
from tkinter import ttk, messagebox, filedialog

class GitHubRepoFinderApp:
    def __init__(self, root):
        self.root = root
        self.root.title("GitHub Repository Finder by Link / URL")
        self.root.geometry("1020x680")
        self.root.minsize(800, 500)

        self.style = ttk.Style()
        try:
            self.style.theme_use("clam")
        except Exception:
            pass

        self.setup_styles()
        self.search_thread = None
        self.stop_requested = False
        self.results_data = []

        self.create_widgets()

    def setup_styles(self):
        bg_main = "#f4f6f9"
        self.root.configure(bg=bg_main)
        
        self.style.configure(".", background=bg_main, font=("Segoe UI", 10))
        self.style.configure("TFrame", background=bg_main)
        self.style.configure("Header.TLabel", font=("Segoe UI", 16, "bold"), foreground="#1a1a2e", background=bg_main)
        self.style.configure("SubHeader.TLabel", font=("Segoe UI", 9), foreground="#555566", background=bg_main)
        self.style.configure("Card.TFrame", background="#ffffff", relief="flat")
        
        self.style.configure("Accent.TButton", font=("Segoe UI", 10, "bold"), background="#2563eb", foreground="#ffffff")
        self.style.map("Accent.TButton",
            background=[("active", "#1d4ed8"), ("disabled", "#93c5fd")],
            foreground=[("disabled", "#ffffff")]
        )
        
        self.style.configure("Secondary.TButton", font=("Segoe UI", 9))
        self.style.configure("Treeview.Heading", font=("Segoe UI", 10, "bold"), background="#e2e8f0", foreground="#1e293b")
        self.style.configure("Treeview", font=("Segoe UI", 9), rowheight=26, background="#ffffff", fieldbackground="#ffffff")
        self.style.map("Treeview", background=[("selected", "#3b82f6")], foreground=[("selected", "#ffffff")])

    def create_widgets(self):
        header_frame = ttk.Frame(self.root, padding="16 14 16 8")
        header_frame.pack(fill="x")

        title_lbl = ttk.Label(header_frame, text="🔍 GitHub Repository Finder", style="Header.TLabel")
        title_lbl.pack(anchor="w")
        desc_lbl = ttk.Label(
            header_frame,
            text="Enter any URL, domain, or string to discover all public GitHub repositories and files containing it.",
            style="SubHeader.TLabel"
        )
        desc_lbl.pack(anchor="w", pady=(2, 0))

        input_card = ttk.Frame(self.root, padding="16 12 16 12", style="Card.TFrame")
        input_card.pack(fill="x", padx=16, pady=(4, 10))

        # Row 1: Search URL / Target text
        r1 = ttk.Frame(input_card, style="Card.TFrame")
        r1.pack(fill="x", pady=4)
        
        ttk.Label(r1, text="Search Link / Text:", font=("Segoe UI", 10, "bold"), background="#ffffff").pack(side="left", padx=(0, 10))
        self.entry_link = ttk.Entry(r1, font=("Segoe UI", 10))
        self.entry_link.pack(side="left", fill="x", expand=True, padx=(0, 10))
        self.entry_link.insert(0, "https://")
        self.entry_link.bind("<Return>", lambda event: self.start_search())

        self.btn_search = ttk.Button(r1, text="🔍 Search Repos", style="Accent.TButton", command=self.start_search)
        self.btn_search.pack(side="left", padx=(0, 6))

        self.btn_stop = ttk.Button(r1, text="⏹ Stop", style="Secondary.TButton", command=self.stop_search, state="disabled")
        self.btn_stop.pack(side="left")

        # Row 2: Search mode & Max items
        r2 = ttk.Frame(input_card, style="Card.TFrame")
        r2.pack(fill="x", pady=(6, 2))

        ttk.Label(r2, text="Search Mode:", background="#ffffff").pack(side="left", padx=(0, 5))
        self.search_mode_var = tk.StringVar(value="code")
        mode_code = ttk.Radiobutton(r2, text="In File Contents (Code Search)", variable=self.search_mode_var, value="code")
        mode_code.pack(side="left", padx=(0, 10))
        mode_repo = ttk.Radiobutton(r2, text="In Repo Description / Readme", variable=self.search_mode_var, value="repo")
        mode_repo.pack(side="left", padx=(0, 20))

        ttk.Label(r2, text="Max Items:", background="#ffffff").pack(side="left", padx=(0, 5))
        self.spin_max_items = ttk.Spinbox(r2, from_=10, to=300, increment=20, width=5)
        self.spin_max_items.set(60)
        self.spin_max_items.pack(side="left", padx=(0, 20))

        # Status & Stats bar
        status_frame = ttk.Frame(self.root, padding="16 2 16 4")
        status_frame.pack(fill="x")
        self.lbl_status = ttk.Label(status_frame, text="Ready. Enter a link and click 'Search Repos'.", font=("Segoe UI", 9, "italic"))
        self.lbl_status.pack(side="left")

        self.lbl_count = ttk.Label(status_frame, text="Total Found: 0 repositories", font=("Segoe UI", 9, "bold"))
        self.lbl_count.pack(side="right")

        # Results Table Frame
        table_frame = ttk.Frame(self.root, padding="16 0 16 8")
        table_frame.pack(fill="both", expand=True)

        columns = ("repo", "file", "owner", "stars", "forks", "url")
        self.tree = ttk.Treeview(table_frame, columns=columns, show="headings", selectmode="browse")
        
        self.tree.heading("repo", text="Repository Name")
        self.tree.heading("file", text="Matched File Path")
        self.tree.heading("owner", text="Owner")
        self.tree.heading("stars", text="⭐ Stars")
        self.tree.heading("forks", text="🍴 Forks")
        self.tree.heading("url", text="Repository URL")

        self.tree.column("repo", width=220, anchor="w")
        self.tree.column("file", width=220, anchor="w")
        self.tree.column("owner", width=120, anchor="w")
        self.tree.column("stars", width=70, anchor="center")
        self.tree.column("forks", width=70, anchor="center")
        self.tree.column("url", width=280, anchor="w")

        scroll_y = ttk.Scrollbar(table_frame, orient="vertical", command=self.tree.yview)
        scroll_x = ttk.Scrollbar(table_frame, orient="horizontal", command=self.tree.xview)
        self.tree.configure(yscrollcommand=scroll_y.set, xscrollcommand=scroll_x.set)

        self.tree.grid(row=0, column=0, sticky="nsew")
        scroll_y.grid(row=0, column=1, sticky="ns")
        scroll_x.grid(row=1, column=0, sticky="ew")

        table_frame.rowconfigure(0, weight=1)
        table_frame.columnconfigure(0, weight=1)

        self.tree.bind("<Double-1>", lambda event: self.open_selected_repo())

        # Action Buttons bottom bar
        bottom_bar = ttk.Frame(self.root, padding="16 6 16 14")
        bottom_bar.pack(fill="x")

        btn_open_repo = ttk.Button(bottom_bar, text="🌐 Open Repo in Browser", command=self.open_selected_repo)
        btn_open_repo.pack(side="left", padx=(0, 8))

        btn_open_file = ttk.Button(bottom_bar, text="📄 Open Matched File", command=self.open_selected_file)
        btn_open_file.pack(side="left", padx=(0, 8))

        btn_copy_url = ttk.Button(bottom_bar, text="📋 Copy Repo URL", command=self.copy_selected_url)
        btn_copy_url.pack(side="left", padx=(0, 8))

        btn_export = ttk.Button(bottom_bar, text="💾 Export Results (JSON/CSV)", command=self.export_results)
        btn_export.pack(side="right")

    def start_search(self):
        query = self.entry_link.get().strip()
        if not query or query == "https://":
            messagebox.showwarning("Input Required", "Please enter a valid link, domain, or search text.")
            return

        self.stop_requested = False
        self.btn_search.configure(state="disabled")
        self.btn_stop.configure(state="normal")
        self.lbl_status.configure(text=f"Searching GitHub for '{query}'...")
        self.lbl_count.configure(text="Total Found: 0 repositories")

        for item in self.tree.get_children():
            self.tree.delete(item)
        self.results_data.clear()

        mode = self.search_mode_var.get()
        try:
            max_items = int(self.spin_max_items.get().strip())
        except ValueError:
            max_items = 60

        self.search_thread = threading.Thread(
            target=self.search_worker,
            args=(query, mode, max_items),
            daemon=True
        )
        self.search_thread.start()

    def stop_search(self):
        self.stop_requested = True
        self.lbl_status.configure(text="Search stopping...")
        self.btn_stop.configure(state="disabled")

    def search_worker(self, query, mode, max_items):
        try:
            headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                "Accept": "application/vnd.github.v3+json"
            }

            page = 1
            per_page = min(max_items, 100)
            collected = 0
            unique_repos = set()

            while collected < max_items and not self.stop_requested:
                encoded_q = urllib.parse.quote(query)
                if mode == "code":
                    url = f"https://api.github.com/search/code?q={encoded_q}&per_page={per_page}&page={page}"
                else:
                    url = f"https://api.github.com/search/repositories?q={encoded_q}&per_page={per_page}&page={page}"

                req = urllib.request.Request(url, headers=headers)
                
                try:
                    with urllib.request.urlopen(req, timeout=15) as resp:
                        rate_remaining = resp.headers.get("X-RateLimit-Remaining", "N/A")
                        data = json.loads(resp.read().decode("utf-8"))
                except urllib.error.HTTPError as e:
                    err_body_raw = e.read().decode("utf-8")
                    err_msg = f"HTTP Error {e.code}: {e.reason}"
                    try:
                        err_body = json.loads(err_body_raw)
                        if "message" in err_body:
                            err_msg += f" - {err_body['message']}"
                    except Exception:
                        if err_body_raw:
                            err_msg += f" - {err_body_raw[:150]}"
                    
                    if e.code == 403 or e.code == 429:
                        err_msg += "\n\n(GitHub Rate Limit reached. Please wait a minute before searching again.)"

                    self.root.after(0, self.on_search_error, err_msg)
                    return
                except Exception as e:
                    self.root.after(0, self.on_search_error, str(e))
                    return

                items = data.get("items", [])
                if not items:
                    break

                page_results = []
                if mode == "code":
                    for item in items:
                        if self.stop_requested or collected >= max_items:
                            break
                        repo_info = item.get("repository", {})
                        repo_full_name = repo_info.get("full_name", "Unknown")
                        repo_url = repo_info.get("html_url", "")
                        owner = repo_info.get("owner", {}).get("login", "")
                        file_path = item.get("path", "")
                        file_html_url = item.get("html_url", "")

                        record = {
                            "repo": repo_full_name,
                            "file": file_path,
                            "owner": owner,
                            "stars": "—",
                            "forks": "—",
                            "url": repo_url,
                            "file_url": file_html_url
                        }
                        page_results.append(record)
                        unique_repos.add(repo_full_name)
                        collected += 1
                else:
                    for item in items:
                        if self.stop_requested or collected >= max_items:
                            break
                        repo_full_name = item.get("full_name", "")
                        repo_url = item.get("html_url", "")
                        owner = item.get("owner", {}).get("login", "")
                        stars = item.get("stargazers_count", 0)
                        forks = item.get("forks_count", 0)

                        record = {
                            "repo": repo_full_name,
                            "file": "(Repo Match)",
                            "owner": owner,
                            "stars": str(stars),
                            "forks": str(forks),
                            "url": repo_url,
                            "file_url": repo_url
                        }
                        page_results.append(record)
                        unique_repos.add(repo_full_name)
                        collected += 1

                self.root.after(0, self.on_batch_found, page_results, len(unique_repos), rate_remaining)

                if len(items) < per_page:
                    break
                page += 1

            self.root.after(0, self.on_search_complete, len(unique_repos))

        except Exception as e:
            self.root.after(0, self.on_search_error, str(e))

    def on_batch_found(self, records, unique_count, rate_remaining):
        for rec in records:
            idx = len(self.results_data)
            self.results_data.append(rec)
            self.tree.insert("", "end", iid=str(idx), values=(
                rec["repo"],
                rec["file"],
                rec["owner"],
                rec["stars"],
                rec["forks"],
                rec["url"]
            ))

        self.lbl_count.configure(text=f"Total: {len(self.results_data)} matches ({unique_count} unique repos)")
        self.lbl_status.configure(text=f"Found {len(self.results_data)} matches so far... (GitHub Rate-Limit Left: {rate_remaining})")

    def on_search_complete(self, unique_count):
        self.btn_search.configure(state="normal")
        self.btn_stop.configure(state="disabled")
        status_txt = f"Search completed! Found {len(self.results_data)} matches across {unique_count} distinct repositories."
        if self.stop_requested:
            status_txt = f"Search stopped by user. Found {len(self.results_data)} matches ({unique_count} repos)."
        self.lbl_status.configure(text=status_txt)

    def on_search_error(self, err_msg):
        self.btn_search.configure(state="normal")
        self.btn_stop.configure(state="disabled")
        self.lbl_status.configure(text=f"Search failed: {err_msg}")
        messagebox.showerror("Search Error", f"Failed to retrieve data from GitHub:\n\n{err_msg}")

    def get_selected_record(self):
        selected = self.tree.selection()
        if not selected:
            messagebox.showinfo("Selection Required", "Please select a row from the list first.")
            return None
        idx = int(selected[0])
        return self.results_data[idx]

    def open_selected_repo(self):
        rec = self.get_selected_record()
        if rec and rec.get("url"):
            webbrowser.open_new_tab(rec["url"])

    def open_selected_file(self):
        rec = self.get_selected_record()
        if rec and rec.get("file_url"):
            webbrowser.open_new_tab(rec["file_url"])

    def copy_selected_url(self):
        rec = self.get_selected_record()
        if rec and rec.get("url"):
            self.root.clipboard_clear()
            self.root.clipboard_append(rec["url"])
            self.lbl_status.configure(text=f"Copied to clipboard: {rec['url']}")

    def export_results(self):
        if not self.results_data:
            messagebox.showinfo("Export", "No results to export.")
            return

        file_path = filedialog.asksaveasfilename(
            defaultextension=".json",
            filetypes=[("JSON file", "*.json"), ("CSV file", "*.csv"), ("Text file", "*.txt")]
        )
        if not file_path:
            return

        try:
            if file_path.endswith(".csv"):
                import csv
                with open(file_path, "w", newline="", encoding="utf-8") as f:
                    writer = csv.DictWriter(f, fieldnames=["repo", "file", "owner", "stars", "forks", "url", "file_url"])
                    writer.writeheader()
                    for r in self.results_data:
                        writer.writerow(r)
            elif file_path.endswith(".txt"):
                with open(file_path, "w", encoding="utf-8") as f:
                    unique_repos = sorted(list(set(r["url"] for r in self.results_data if r.get("url"))))
                    f.write("\n".join(unique_repos))
            else:
                with open(file_path, "w", encoding="utf-8") as f:
                    json.dump(self.results_data, f, indent=2)

            messagebox.showinfo("Export Successful", f"Saved {len(self.results_data)} results to:\n{file_path}")
        except Exception as e:
            messagebox.showerror("Export Failed", f"Could not save file:\n{e}")

def main():
    root = tk.Tk()
    app = GitHubRepoFinderApp(root)
    root.mainloop()

if __name__ == "__main__":
    main()
