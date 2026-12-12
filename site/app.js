const requestedTheme = new URLSearchParams(location.search).get("theme");
if (requestedTheme === "light" || requestedTheme === "dark") {
  document.documentElement.dataset.theme = requestedTheme;
}

const menuButton = document.querySelector(".menu-button");
const masthead = document.querySelector(".masthead");
const narrow = matchMedia("(max-width: 1023px)");

function setMenu(open) {
  menuButton.setAttribute("aria-expanded", String(open));
}

function updateNavigation() {
  menuButton.hidden = !narrow.matches;
  setMenu(false);
}

updateNavigation();
narrow.addEventListener("change", updateNavigation);
menuButton.addEventListener("click", () =>
  setMenu(menuButton.getAttribute("aria-expanded") !== "true"),
);
masthead.addEventListener("click", (event) => {
  if (event.target.closest("a")) setMenu(false);
});
document.addEventListener("pointerdown", (event) => {
  if (!masthead.contains(event.target)) setMenu(false);
});
masthead.addEventListener("focusout", (event) => {
  if (!masthead.contains(event.relatedTarget)) setMenu(false);
});
masthead.addEventListener("keydown", (event) => {
  if (event.key === "Escape" && menuButton.getAttribute("aria-expanded") === "true") {
    setMenu(false);
    menuButton.focus();
  }
});

const modeTabs = document.querySelector(".mode-tabs");
const tabs = Array.from(modeTabs.querySelectorAll('[role="tab"]'));

function selectMode(selected) {
  for (const tab of tabs) {
    const active = tab === selected;
    tab.setAttribute("aria-selected", String(active));
    tab.tabIndex = active ? 0 : -1;
    document.getElementById(tab.getAttribute("aria-controls")).hidden = !active;
  }
}

for (const [index, tab] of tabs.entries()) {
  tab.addEventListener("click", () => selectMode(tab));
  tab.addEventListener("keydown", (event) => {
    const next = {
      ArrowLeft: tabs[(index + tabs.length - 1) % tabs.length],
      ArrowRight: tabs[(index + 1) % tabs.length],
      Home: tabs[0],
      End: tabs[tabs.length - 1],
    }[event.key];
    if (!next) return;
    event.preventDefault();
    selectMode(next);
    next.focus();
  });
}
selectMode(tabs[0]);
modeTabs.hidden = false;

const copy = document.querySelector(".copy-button");
const command = document.getElementById("helm-command");
const copyStatus = document.querySelector(".copy-status");
let resetFeedback;

copy.hidden = false;
copy.addEventListener("click", async () => {
  const label = copy.querySelector("span");
  const icon = copy.querySelector("use");
  try {
    await navigator.clipboard.writeText(command.textContent);
    label.textContent = "Copied";
    copyStatus.classList.add("sr-only");
    icon.setAttribute("href", "./assets/icons.svg#check");
    copyStatus.textContent = "Helm command copied.";
  } catch {
    const selection = window.getSelection();
    selection?.selectAllChildren(command);
    icon.setAttribute("href", "./assets/icons.svg#copy");
    copyStatus.classList.remove("sr-only");
    label.textContent = "Selected";
    copyStatus.textContent = "Use your device’s Copy command to copy the selected text.";
  }

  clearTimeout(resetFeedback);
  resetFeedback = setTimeout(() => {
    label.textContent = "Copy";
    icon.setAttribute("href", "./assets/icons.svg#copy");
    copyStatus.textContent = "";
  }, 3200);
});
