SRC := $(shell find src -name "*.java")
OUT := out

compile:
	mkdir -p $(OUT)
	javac -d $(OUT) $(SRC)

run: compile
	java -cp $(OUT) Main

clean:
	rm -rf $(OUT)