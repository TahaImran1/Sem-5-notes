const content = document.getElementById("main-content");
const sidebar = document.getElementById("sidebar");
const menu = document.getElementById("menu-toggle");
const backdrop = document.getElementById("sidebar-backdrop");
const mobile = window.matchMedia("(max-width: 768px)");
const topicList = document.getElementById("topic-list");
const topicToggle = sidebar.querySelector(".nav-section-title");
const search = document.getElementById("search-input");
const previous = document.getElementById("prev-btn");
const next = document.getElementById("next-btn");
const backToTop = document.getElementById("back-to-top");
const topics = Array.from(topicList.querySelectorAll("a"), link => ({
  link,
  panel: document.getElementById(link.hash.slice(1)),
  title: link.querySelector(".nav-topic-title").textContent
}));

function setSidebarOpen(open) {
  sidebar.classList.toggle("open", open);
  backdrop.classList.toggle("active", open);
  menu.setAttribute("aria-expanded", String(open));
  sidebar.inert = mobile.matches && !open;
}

function setTopicsExpanded(expanded) {
  topicToggle.setAttribute("aria-expanded", String(expanded));
  topicList.hidden = !expanded;
}

function setAdjacentTopic(button, topic) {
  button.hidden = !topic;
  if (topic) {
    button.dataset.hash = topic.link.hash;
    button.querySelector(".btn-title").textContent = topic.title;
  }
}

function showTopicFromHash() {
  const target = document.getElementById(window.location.hash.slice(1));
  const panel = target?.closest(".topic-card") ?? topics[0].panel;
  const index = topics.findIndex(topic => topic.panel === panel);

  for (const topic of topics) {
    const active = topic.panel === panel;
    topic.panel.hidden = !active;
    topic.link.classList.toggle("active", active);
    if (active) {
      topic.link.setAttribute("aria-current", "location");
    } else {
      topic.link.removeAttribute("aria-current");
    }
  }
  setTopicsExpanded(true);
  setAdjacentTopic(previous, topics[index - 1]);
  setAdjacentTopic(next, topics[index + 1]);

  if (target) {
    const heading = target === panel ? panel.querySelector("h2") : target;
    heading.tabIndex = -1;
    heading.focus({ preventScroll: true });
    target.scrollIntoView({ block: "start" });
  } else {
    content.scrollTop = 0;
  }
}

menu.addEventListener("click", () => setSidebarOpen(!sidebar.classList.contains("open")));
backdrop.addEventListener("click", () => {
  setSidebarOpen(false);
  menu.focus();
});
mobile.addEventListener("change", () => setSidebarOpen(false));
document.addEventListener("keydown", event => {
  if (event.key === "Escape" && sidebar.classList.contains("open")) {
    setSidebarOpen(false);
    menu.focus();
  }
});
topicToggle.addEventListener("click", () => setTopicsExpanded(topicList.hidden));
topicList.addEventListener("click", event => {
  const link = event.target.closest("a");
  if (link && sidebar.classList.contains("open") && !event.ctrlKey && !event.metaKey && !event.shiftKey && !event.altKey) {
    setSidebarOpen(false);
    if (window.location.hash === link.hash) showTopicFromHash();
  }
});
search.addEventListener("input", () => {
  const query = search.value.trim().toLowerCase();
  if (query) setTopicsExpanded(true);
  for (const topic of topics) {
    topic.link.parentElement.hidden = !topic.title.toLowerCase().includes(query);
  }
});
for (const button of [previous, next]) {
  button.addEventListener("click", () => { window.location.hash = button.dataset.hash; });
}
backToTop.addEventListener("click", () => content.scrollTo({ top: 0, behavior: "smooth" }));
content.addEventListener("scroll", () => {
  backToTop.style.display = content.scrollTop > 300 ? "flex" : "none";
});
window.addEventListener("hashchange", showTopicFromHash);

setSidebarOpen(false);
showTopicFromHash();
previous.closest("nav").hidden = false;
