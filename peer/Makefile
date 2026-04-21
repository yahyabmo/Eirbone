SRC := $(shell find src -name "*.java")
OUT := out
CP := lib/*:$(OUT)
CONFIG ?= Config.ini


compile:
	mkdir -p $(OUT)
	javac -cp "lib/*" -d $(OUT) $(SRC)

run: compile
	java -cp $(CP) Main $(CONFIG)

clean:
	rm -rf $(OUT)
