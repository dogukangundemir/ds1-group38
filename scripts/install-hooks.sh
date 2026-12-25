#!/bin/sh
git config core.hooksPath .githooks
git config commit.template .gitmessage
chmod +x .githooks/*
echo "Git hooks and commit message template installed."
