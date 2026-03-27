SRC := $(shell find src -name "*.java")
OUT := out
CP := lib/*:$(OUT)

compile:
	mkdir -p $(OUT)
	javac -cp "lib/*" -d $(OUT) $(SRC)

run: compile
	java -cp $(CP) Main

clean:
	rm -rf $(OUT)
