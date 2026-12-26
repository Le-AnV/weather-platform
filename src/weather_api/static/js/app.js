const buttons = document.querySelectorAll(".expand-btn");

buttons.forEach((button) => {
  button.addEventListener("click", () => {
    const targetId = button.dataset.target;
    const targetPanel = document.getElementById(targetId);

    if (!targetPanel) {
      return;
    }

    const isOpening = targetPanel.hasAttribute("hidden");

    buttons.forEach((otherButton) => {
      const otherTarget = document.getElementById(otherButton.dataset.target);
      if (otherTarget) {
        otherTarget.setAttribute("hidden", "hidden");
      }
      otherButton.classList.remove("open");
    });

    if (isOpening) {
      targetPanel.removeAttribute("hidden");
      button.classList.add("open");
    }
  });
});
