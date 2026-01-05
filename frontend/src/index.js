import React from "react";
import ReactDOM from "react-dom/client";
import App from "./App";
import "./App.css";

const container = document.getElementById("root");

// ❗ absolutely no guards, no globals, no hacks
const root = ReactDOM.createRoot(container);

root.render(<App />);
