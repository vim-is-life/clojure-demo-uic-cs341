# concurrently-clojuring

Repository for the work for Homework 6 of UIC's CS 341 class.
The assignment was to pick a programming language of your choice, do research on it,
and create an interesting demo to show it off and explore one or two of the unique 
features about the language.
We chose to focus on Clojure, which is a language in the Lisp family that runs natively on the JVM 
but can also run on the .NET runtime with ClojureCLR or wherever JavaScript can run with ClojureScript.

In order to show off Clojure's concurrency features, we decided to model a producer consumer problem.
We simulate many customers being in line to checkout at a grocery store, and the user can choose the 
number of cashiers that will be available to process the customers.
We used a channel to represent the checkout line, and each cashier would pull from the channel to process 
the next customer.
This demo helps to show how well suited Clojure is for concurrent workloads, especially with native
language features like channels, which increase ergonomics and ease of writing correct 
multithreaded code compared to using locks.

## Running the program

Below are instructions on how to run the compiled, pre-built program.

1. As a first step, regardless of platform, you should download 
   the Java JDK that is appropriate for your platform:
  - <https://www.oracle.com/java/technologies/downloads/>
  - You should also ensure that Java is installed and in your 
    system's `$PATH` (Linux/MacOS) or `%PATH%` (Windows) 
    environment variables.
2. You should also download this folder/clone this repository to your computer.
3. Open the folder/repository root in a terminal on your local
   Machine (ie. Powershell or Terminal app on Windows).
4. From the repository root (ie same folder/directory as this README file),
   run the below:
   
   ```sh
   java -jar target/uberjar/concurrently-clojuring-0.1.0-SNAPSHOT-standalone.jar <num-cashiers>
   ```

   where `<num-cashiers>` is the number of cashiers you want to run the simulation with. 

## Examples

Here I am running the simulation with just 1 cashier:

```sh
java -jar target/uberjar/concurrently-clojuring-0.1.0-SNAPSHOT-standalone.jar 1
```

And here I am running the simulation with 5 cashiers:

```sh
java -jar target/uberjar/concurrently-clojuring-0.1.0-SNAPSHOT-standalone.jar 5
```

## License
    
Copyright © 2026 Levell Kensey and Daunovan McCullough

This program and the accompanying materials are made available under the
terms of the Eclipse Public License 2.0 which is available at
http://www.eclipse.org/legal/epl-2.0.

This Source Code may also be made available under the following Secondary
Licenses when the conditions for such availability set forth in the Eclipse
Public License, v. 2.0 are satisfied: GNU General Public License as published by
the Free Software Foundation, either version 2 of the License, or (at your
option) any later version, with the GNU Classpath Exception which is available
at https://www.gnu.org/software/classpath/license.html.
