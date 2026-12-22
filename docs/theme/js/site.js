// Small, dependency-free reading and navigation affordances for the mdBook theme.
(function () {
    "use strict";

    function currentFile() {
        var file = location.pathname.split("/").pop();
        return /\.html$/.test(file) ? file : "index.html";
    }

    function setLanguage() {
        var inRu = /\/ru\//.test(location.pathname);
        var file = currentFile();
        var target = file === "print.html" || file === "404.html" ? "index.html" : file;

        if (file === "index.html") {
            document.title = inRu
                ? "Uzda — декларативный конструктор LLM-харнессов"
                : "Uzda — Declarative LLM Harness Runtime";
        }
        document.documentElement.lang = inRu ? "ru" : "en";

        var buttons = document.querySelector(".right-buttons");
        if (!buttons || document.getElementById("lang-switch")) return;

        var link = document.createElement("a");
        link.id = "lang-switch";
        link.rel = "alternate";
        link.hreflang = inRu ? "en" : "ru";
        link.href = inRu ? "../" + target : "ru/" + target;
        link.textContent = inRu ? "English" : "Русский";
        link.title = inRu ? "Read this page in English" : "Читать эту страницу по-русски";
        buttons.prepend(link);
    }

    function addReadingProgress() {
        var track = document.createElement("div");
        track.id = "uzda-reading-progress";
        track.setAttribute("aria-hidden", "true");
        var bar = document.createElement("span");
        track.appendChild(bar);
        document.body.appendChild(track);

        var ticking = false;
        function update() {
            var root = document.documentElement;
            var max = root.scrollHeight - root.clientHeight;
            var progress = max > 0 ? Math.min(1, Math.max(0, root.scrollTop / max)) : 0;
            bar.style.width = (progress * 100).toFixed(2) + "%";
            ticking = false;
        }
        window.addEventListener("scroll", function () {
            if (!ticking) {
                window.requestAnimationFrame(update);
                ticking = true;
            }
        }, { passive: true });
        window.addEventListener("resize", update, { passive: true });
        update();
    }

    function addBackToTop() {
        var button = document.createElement("button");
        button.id = "uzda-back-to-top";
        button.type = "button";
        button.textContent = "↑";
        button.setAttribute("aria-label", "Back to top");
        button.title = "Back to top";
        document.body.appendChild(button);

        function update() {
            button.classList.toggle("is-visible", window.scrollY > 480);
        }
        window.addEventListener("scroll", update, { passive: true });
        button.addEventListener("click", function () {
            window.scrollTo({ top: 0, behavior: "smooth" });
        });
        update();
    }

    function addCopyableHeadings() {
        var headings = document.querySelectorAll("#mdbook-content h2[id], #mdbook-content h3[id]");
        var status = document.createElement("div");
        status.id = "uzda-copy-status";
        status.setAttribute("role", "status");
        status.setAttribute("aria-live", "polite");
        document.body.appendChild(status);

        var statusTimer;
        function announce(message) {
            status.textContent = message;
            status.classList.add("is-visible");
            window.clearTimeout(statusTimer);
            statusTimer = window.setTimeout(function () {
                status.classList.remove("is-visible");
            }, 1500);
        }

        headings.forEach(function (heading) {
            var button = document.createElement("button");
            button.type = "button";
            button.className = "uzda-copy-anchor";
            button.textContent = "#";
            button.setAttribute("aria-label", "Copy link to “" + heading.textContent.trim() + "”");
            button.title = "Copy link to this section";
            button.addEventListener("click", function () {
                var url = new URL(location.href);
                url.hash = heading.id;
                if (navigator.clipboard && navigator.clipboard.writeText) {
                    navigator.clipboard.writeText(url.href).then(function () {
                        announce("Section link copied");
                    }).catch(function () {
                        announce(url.href);
                    });
                } else {
                    window.prompt("Copy this section link:", url.href);
                }
            });
            heading.appendChild(button);
        });
    }

    function init() {
        setLanguage();
        addReadingProgress();
        addBackToTop();
        addCopyableHeadings();
    }

    if (document.readyState === "loading") {
        document.addEventListener("DOMContentLoaded", init, { once: true });
    } else {
        init();
    }
})();
